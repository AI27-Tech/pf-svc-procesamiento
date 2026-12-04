package procesamiento_test

import (
	"database/sql"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/migrate"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

func normalizada(t *testing.T, vehicleID string, locatedAt time.Time) ingest.PosicionNormalizada {
	t.Helper()
	lat, lon := 10.5, -20.25
	n, err := ingest.Normalizar(ingest.Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: vehicleID, Lat: &lat, Lon: &lon,
		LocatedAt: locatedAt, ReceivedAt: ahoraPrueba, Payload: []byte(`{"sintetico":true}`),
	})
	requiere(t, err)
	return n
}

// atribuidas lee viaje_id y cliente_id (nulos como "") de la serie de un vehículo.
func atribuidas(t *testing.T, e *entorno, vehicleID string) (unidad, viaje, cliente string, filas int) {
	t.Helper()
	var u, v, c sql.NullString
	requiere(t, e.pool.QueryRow(e.ctx,
		`SELECT count(*) FROM procesamiento.posicion WHERE vehicle_id = $1`, vehicleID).Scan(&filas))
	if filas > 0 {
		requiere(t, e.pool.QueryRow(e.ctx,
			`SELECT unidad_id, viaje_id, cliente_id FROM procesamiento.posicion WHERE vehicle_id = $1 LIMIT 1`, vehicleID).
			Scan(&u, &v, &c))
	}
	return u.String, v.String, c.String, filas
}

// Atribución de punta a punta contra el almacén y la proyección reales:
// con viaje, sin viaje, sin dispositivo y duplicada.
func TestAtribucionDePuntaAPunta(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)

	// Correspondencia sintética: dos vehículos con unidad, uno sin unidad.
	for veh, u := range map[string]*string{"100001": strptr("u-viaje"), "100002": strptr("u-libre"), "100004": nil} {
		requiere(t, e.store.GuardarDispositivo(e.ctx, procesamiento.DispositivoGPS{
			Fuente: "motive", VehicleID: veh, UnidadID: u, VIN: "VIN-" + veh, Number: "N-" + veh, EstadoRecepcion: "activo",
		}))
	}
	viaje(t, e, proy, "v-curso", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u-viaje")

	casos := []struct {
		vehiculo               string
		unidad, viaje, cliente string
		quiere                 procesamiento.Resultado
	}{
		{"100001", "u-viaje", "v-curso", "c-v-curso", procesamiento.Resultado{}},
		{"100002", "u-libre", "", "", procesamiento.Resultado{SinViaje: true}},
		{"100003", "", "", "", procesamiento.Resultado{NoAtribuida: true}}, // sin dispositivo
		{"100004", "", "", "", procesamiento.Resultado{NoAtribuida: true}}, // dispositivo sin unidad
	}
	for _, c := range casos {
		got, err := at.Registrar(e.ctx, normalizada(t, c.vehiculo, ahoraPrueba))
		requiere(t, err)
		if got != c.quiere {
			t.Errorf("%s: resultado %+v, quería %+v", c.vehiculo, got, c.quiere)
		}
		u, v, cl, filas := atribuidas(t, e, c.vehiculo)
		if filas != 1 || u != c.unidad || v != c.viaje || cl != c.cliente {
			t.Errorf("%s: fila (%q,%q,%q) x%d, quería (%q,%q,%q) x1", c.vehiculo, u, v, cl, filas, c.unidad, c.viaje, c.cliente)
		}
	}

	// Estado vivo solo para unidades atribuidas.
	vivo, err := e.store.PosicionVigente(e.ctx, "u-viaje")
	requiere(t, err)
	if vivo.ViajeID == nil || *vivo.ViajeID != "v-curso" {
		t.Errorf("posicion_actual sin viaje: %+v", vivo)
	}

	// La misma muestra otra vez es duplicada y no agrega fila.
	got, err := at.Registrar(e.ctx, normalizada(t, "100001", ahoraPrueba))
	requiere(t, err)
	if !got.Duplicada {
		t.Errorf("quería duplicada: %+v", got)
	}
	if _, _, _, filas := atribuidas(t, e, "100001"); filas != 1 {
		t.Errorf("filas tras duplicado = %d", filas)
	}
}

// serie lee unidad_id, gps_id y viaje_id de la única muestra de un vehículo.
func serie(t *testing.T, e *entorno, vehicleID string) (unidad, gps, viaje string) {
	t.Helper()
	var u, g, v sql.NullString
	requiere(t, e.pool.QueryRow(e.ctx,
		`SELECT unidad_id, gps_id, viaje_id FROM procesamiento.posicion WHERE vehicle_id = $1`, vehicleID).Scan(&u, &g, &v))
	return u.String, g.String, v.String
}

func dispositivo(t *testing.T, e *entorno, vehicleID, unidad string) {
	t.Helper()
	requiere(t, e.store.GuardarDispositivo(e.ctx, procesamiento.DispositivoGPS{
		Fuente: "motive", VehicleID: vehicleID, GPSID: strptr("gps-" + vehicleID), UnidadID: &unidad,
		VIN: "VIN-" + vehicleID, Number: "N-" + vehicleID, EstadoRecepcion: "activo",
	}))
}

// DT-38 caso 1: la correspondencia llega después de la muestra. Al repetirse,
// la serie gana unidad y gps (no viaje) y la unidad tiene posición vigente.
func TestReatribuirMuestraRepetidaSinUnidad(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)
	n := normalizada(t, "200001", ahoraPrueba)

	got, err := at.Registrar(e.ctx, n)
	requiere(t, err)
	if !got.NoAtribuida {
		t.Fatalf("la primera vez no debía atribuirse: %+v", got)
	}
	dispositivo(t, e, "200001", "u-tarde")
	viaje(t, e, proy, "v-tarde", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u-tarde")

	for i := 0; i < 3; i++ { // la repetición N veces no cambia nada más
		got, err = at.Registrar(e.ctx, n)
		requiere(t, err)
		if !got.Duplicada || got.NoAtribuida {
			t.Fatalf("repetición %d: resultado %+v", i, got)
		}
		if u, g, v := serie(t, e, "200001"); u != "u-tarde" || g != "gps-200001" || v != "" {
			t.Fatalf("repetición %d: serie (%q,%q,%q), quería (u-tarde,gps-200001,\"\")", i, u, g, v)
		}
	}
	vivo, err := e.store.PosicionVigente(e.ctx, "u-tarde")
	requiere(t, err)
	if vivo.ViajeID == nil || *vivo.ViajeID != "v-tarde" || vivo.DedupKey != n.DedupKey {
		t.Errorf("posicion_actual: %+v", vivo)
	}
}

// DT-38 caso 2: la unidad entra a viaje en curso después de la muestra. El
// estado vivo gana viaje y cliente; la serie no.
func TestReatribuirMuestraRepetidaSinViaje(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)
	dispositivo(t, e, "200002", "u-sin-viaje")
	n := normalizada(t, "200002", ahoraPrueba)

	got, err := at.Registrar(e.ctx, n)
	requiere(t, err)
	if !got.SinViaje {
		t.Fatalf("la primera vez no debía tener viaje: %+v", got)
	}
	viaje(t, e, proy, "v-nuevo", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u-sin-viaje")

	for i := 0; i < 3; i++ {
		got, err = at.Registrar(e.ctx, n)
		requiere(t, err)
		if !got.Duplicada || got.SinViaje {
			t.Fatalf("repetición %d: resultado %+v", i, got)
		}
		vivo, err := e.store.PosicionVigente(e.ctx, "u-sin-viaje")
		requiere(t, err)
		if vivo.ViajeID == nil || *vivo.ViajeID != "v-nuevo" || vivo.ClienteID == nil || *vivo.ClienteID != "c-v-nuevo" {
			t.Fatalf("repetición %d: posicion_actual %+v", i, vivo)
		}
		if _, _, v := serie(t, e, "200002"); v != "" {
			t.Fatalf("la serie no debe ganar viaje, tiene %q", v)
		}
	}
}

// Una muestra repetida más vieja que la vigente no retrocede el estado vivo,
// aunque ahora sí tenga viaje.
func TestReatribuirNoRetrocedeEstadoVivo(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)
	dispositivo(t, e, "200003", "u-avanza")
	vieja := normalizada(t, "200003", ahoraPrueba.Add(-time.Hour))
	nueva := normalizada(t, "200003", ahoraPrueba)

	_, err := at.Registrar(e.ctx, vieja)
	requiere(t, err)
	_, err = at.Registrar(e.ctx, nueva)
	requiere(t, err)
	viaje(t, e, proy, "v-avanza", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u-avanza")
	_, err = at.Registrar(e.ctx, vieja)
	requiere(t, err)

	vivo, err := e.store.PosicionVigente(e.ctx, "u-avanza")
	requiere(t, err)
	if vivo.DedupKey != nueva.DedupKey || !vivo.LocatedAt.Equal(nueva.LocatedAt) || vivo.ViajeID != nil {
		t.Errorf("el estado vivo retrocedió o se atribuyó con una muestra vieja: %+v", vivo)
	}
}

// El rol solo puede completar unidad_id y gps_id de la serie, nada más.
func TestPrivilegioReatribuirSerie(t *testing.T) {
	e := preparar(t)
	mustExec(t, e.ctx, e.pool, `
		INSERT INTO procesamiento.posicion
		  (dedup_key, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, payload)
		VALUES ('k9', 'motive', 'unidad', 'veh-9', 19, -99, now(), now(), '{}')`)
	mustExec(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET unidad_id = 'u', gps_id = 'g' WHERE dedup_key = 'k9'`)
	mustDeny(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET viaje_id = 'v' WHERE dedup_key = 'k9'`,
		"permission denied for table posicion", "la serie no gana viaje")
}

// Cambio de unidad: la serie ya tiene A, el dispositivo pasa a B y la misma
// muestra se repite. La serie sigue con A y posicion_actual de B no la recibe.
func TestReatribuirNoProyectaMuestraDeOtraUnidad(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)
	dispositivo(t, e, "200004", "u-a")
	viaje(t, e, proy, "v-a", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u-a")
	viaje(t, e, proy, "v-b", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u-b")
	n := normalizada(t, "200004", ahoraPrueba)

	_, err := at.Registrar(e.ctx, n)
	requiere(t, err)
	dispositivo(t, e, "200004", "u-b") // el dispositivo cambia de unidad

	for i := 0; i < 2; i++ {
		got, err := at.Registrar(e.ctx, n)
		requiere(t, err)
		if !got.Duplicada {
			t.Fatalf("repetición %d: debía ser duplicada: %+v", i, got)
		}
		if u, _, _ := serie(t, e, "200004"); u != "u-a" {
			t.Fatalf("repetición %d: la serie quedó con %q, quería u-a", i, u)
		}
		if _, err := e.store.PosicionVigente(e.ctx, "u-b"); err == nil {
			t.Fatalf("repetición %d: posicion_actual de u-b recibió la muestra de u-a", i)
		}
	}
	vivo, err := e.store.PosicionVigente(e.ctx, "u-a")
	requiere(t, err)
	if vivo.DedupKey != n.DedupKey {
		t.Errorf("u-a perdió su posición vigente: %+v", vivo)
	}
}

// El upsert con la misma dedup_key no pisa un viaje_id ya presente por otro ni
// lo pone en NULL.
func TestReatribuirNoPisaViajeDistinto(t *testing.T) {
	e := preparar(t)
	n := normalizada(t, "200005", ahoraPrueba)
	u := "u-viaje"
	base := procesamiento.Posicion{
		Fuente: n.Fuente, Objeto: n.Objeto, VehicleID: n.VehicleID, UnidadID: &u,
		Lat: n.Lat, Lon: n.Lon, LocatedAt: n.LocatedAt, ReceivedAt: n.ReceivedAt,
		Payload: n.Payload, DedupKey: n.DedupKey,
	}
	con := func(viaje, cliente *string) procesamiento.Posicion {
		p := base
		p.ViajeID, p.ClienteID = viaje, cliente
		return p
	}
	_, err := e.store.RegistrarPosicion(e.ctx, con(strptr("v1"), nil))
	requiere(t, err)
	for _, p := range []procesamiento.Posicion{con(strptr("v2"), strptr("c2")), con(nil, strptr("c2"))} {
		_, err = e.store.RegistrarPosicion(e.ctx, p)
		requiere(t, err)
		vivo, err := e.store.PosicionVigente(e.ctx, u)
		requiere(t, err)
		if vivo.ViajeID == nil || *vivo.ViajeID != "v1" {
			t.Fatalf("el viaje vigente cambió: %+v", vivo.ViajeID)
		}
	}
}

// El rol solo puede reescribir unidad_id y gps_id de la serie; reaplicar las
// migraciones conserva ese GRANT por columna.
func TestPrivilegioPorColumnaSobreviveReaplicar(t *testing.T) {
	e := preparar(t)
	resolver := func(string) (migrate.Ejecutor, error) { return e.admin, nil }
	for i := 0; i < 2; i++ {
		requiere(t, migrate.Aplicar(e.ctx, migrations.Modulo(), resolver))
	}
	mustExec(t, e.ctx, e.pool, `
		INSERT INTO procesamiento.posicion
		  (dedup_key, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, payload)
		VALUES ('k10', 'motive', 'unidad', 'veh-10', 19, -99, now(), now(), '{}')`)
	for _, col := range []string{"viaje_id = 'v'", "cliente_id = 'c'", "received_at = now()", "dedup_key = 'x'", "payload = '{}'", "lat = 0"} {
		mustDeny(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET `+col+` WHERE dedup_key = 'k10'`,
			"permission denied for table posicion", "no se reescribe "+col)
	}
	mustExec(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET unidad_id = 'u', gps_id = 'g' WHERE dedup_key = 'k10'`)
}
