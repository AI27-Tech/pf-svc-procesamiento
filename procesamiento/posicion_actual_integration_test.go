package procesamiento_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-pkg-platform-go/migrate"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
	"github.com/google/uuid"
)

// Todos los datos son sintéticos: la dirección y las coordenadas no existen.
const direccionSintetica = "Calle Sintetica 123, Colonia Ficticia, Ciudad Ejemplo"

// muestraEstacionada es una muestra de un vehículo apagado y detenido, con dirección.
func muestraEstacionada(t *testing.T, vehicleID string, located time.Time) ingest.PosicionNormalizada {
	t.Helper()
	lat, lon, kph := 10.5, -20.25, 0.0
	off, dir := "off", direccionSintetica
	n, err := ingest.Normalizar(ingest.Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: vehicleID, Lat: &lat, Lon: &lon,
		LocatedAt: located, ReceivedAt: ahoraPrueba, Velocidad: &kph, EstadoVehiculo: &off, Direccion: &dir,
		Payload: []byte(`{"sintetico":"` + vehicleID + `"}`),
	})
	requiere(t, err)
	return n
}

func hayPosicion(e *entorno, unidad string) bool {
	_, err := e.store.PosicionVigente(e.ctx, unidad)
	return err == nil
}

// DEC-165 #4: un vehículo estacionado y enlazado DESPUÉS muestra su última
// muestra aunque sea anterior al enlace; la serie sigue sin unidad (DEC-163).
func TestPosicionActualDeUnaMuestraAnteriorAlEnlace(t *testing.T) {
	e := preparar(t)
	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	vieja := muestraEstacionada(t, "m-park", ahoraPrueba.Add(-5*24*time.Hour))

	got, err := at.Registrar(e.ctx, vieja)
	requiere(t, err)
	if !got.NoAtribuida {
		t.Fatalf("sin enlace debía quedar sin atribuir: %+v", got)
	}
	// Enlace y unidad llegan después, con un viaje ya en curso.
	viaje(t, e, proy, "v-curso", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u1")
	abierto(t, e, en, "e1", "m-park", "veh-park", ahoraPrueba.Add(-time.Hour))
	if hayPosicion(e, "u1") {
		t.Fatal("solo enlace, sin unidad: no hay a quién mostrarle la posición")
	}
	estado(t, e, en, "u1", "veh-park", ahoraPrueba.Add(-time.Hour))

	vivo, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.DedupKey != vieja.DedupKey || !vivo.LocatedAt.Equal(vieja.LocatedAt) {
		t.Fatalf("la posición actual no es la muestra vieja: %+v", vivo)
	}
	if vivo.EstadoVehiculo == nil || *vivo.EstadoVehiculo != "off" || vivo.Velocidad == nil || *vivo.Velocidad != 0 {
		t.Errorf("estado/velocidad: %+v %+v", vivo.EstadoVehiculo, vivo.Velocidad)
	}
	if vivo.Direccion == nil || *vivo.Direccion != direccionSintetica {
		t.Errorf("dirección: %v", vivo.Direccion)
	}
	if vivo.ViajeID != nil || vivo.ClienteID != nil {
		t.Errorf("la reposición no estampa viaje ni cliente: %+v %+v", vivo.ViajeID, vivo.ClienteID)
	}
	// La serie NO se reescribe: la muestra anterior al enlace sigue sin unidad.
	if u, _, _ := serie(t, e, "m-park"); u != "" {
		t.Errorf("la serie debía seguir sin unidad, tiene %q", u)
	}
	// Repetir el evento y el polling no cambia ni duplica nada.
	estado(t, e, en, "u1", "veh-park", ahoraPrueba.Add(-time.Hour))
	if _, err := at.Registrar(e.ctx, vieja); err != nil {
		t.Fatal(err)
	}
	otra, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if otra.DedupKey != vivo.DedupKey {
		t.Errorf("idempotencia: %+v", otra)
	}
	if u, _, _ := serie(t, e, "m-park"); u != "" {
		t.Errorf("el polling no debe atribuir en la serie una muestra anterior al enlace: %q", u)
	}
}

// El enlace llega ANTES que la unidad y al revés: en cualquier orden queda igual.
func TestPosicionActualNoDependeDelOrdenDeLosEventos(t *testing.T) {
	e := preparar(t)
	en := enlaces(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proyeccion(e))
	_, err := at.Registrar(e.ctx, muestraEstacionada(t, "m-1", ahoraPrueba.Add(-72*time.Hour)))
	requiere(t, err)
	estado(t, e, en, "u1", "veh-1", ahoraPrueba.Add(-time.Hour)) // primero la unidad
	if hayPosicion(e, "u1") {
		t.Fatal("sin enlace no hay vehículo vigente")
	}
	abierto(t, e, en, "e1", "m-1", "veh-1", ahoraPrueba.Add(-time.Hour)) // después el enlace
	if !hayPosicion(e, "u1") {
		t.Fatal("al llegar el enlace la unidad debía mostrar la última muestra")
	}
}

// Un vehículo sin ninguna muestra no deja fila: la lectura da NoEncontrado.
func TestPosicionActualDeVehiculoSinMuestras(t *testing.T) {
	e := preparar(t)
	en := enlaces(e)
	abierto(t, e, en, "e1", "m-vacio", "veh-vacio", ahoraPrueba.Add(-time.Hour))
	estado(t, e, en, "u1", "veh-vacio", ahoraPrueba.Add(-time.Hour))
	_, err := e.store.PosicionVigente(e.ctx, "u1")
	if platformerrors.AsCategory(err) != platformerrors.CategoryNoEncontrado {
		t.Fatalf("quería NoEncontrado, got %v", err)
	}
	var filas int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.posicion_actual`).Scan(&filas))
	if filas != 0 {
		t.Errorf("no debía haber fila, hay %d", filas)
	}
}

// Regla 2b: una unidad no muestra la posición de un vehículo que ya no es suyo.
func TestPosicionActualNoMuestraElVehiculoAnterior(t *testing.T) {
	e := preparar(t)
	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	enlazar(t, e, "m-a", "u1") // enlace y unidad desde hace 48 h
	viejaA := muestraEstacionada(t, "m-a", ahoraPrueba.Add(-2*time.Hour))
	_, err := at.Registrar(e.ctx, viejaA)
	requiere(t, err)
	if !hayPosicion(e, "u1") {
		t.Fatal("u1 debía mostrar el vehículo A")
	}

	// u1 pasa al vehículo B, que aún no tiene muestras: ya no muestra la de A.
	abierto(t, e, en, "e-b", "m-b", "veh-m-b", ahoraPrueba.Add(-time.Hour))
	estado(t, e, en, "u1", "veh-m-b", ahoraPrueba.Add(-time.Hour))
	if hayPosicion(e, "u1") {
		t.Fatal("u1 mostró la posición de A, que ya no es suyo")
	}
	// La muestra de A se repite (el polling la reenvía): sigue sin proyectarse a u1.
	for i := 0; i < 2; i++ {
		_, err = at.Registrar(e.ctx, viejaA)
		requiere(t, err)
		if hayPosicion(e, "u1") {
			t.Fatalf("repetición %d: la muestra de A volvió a u1", i)
		}
	}

	// Llega una muestra de B MÁS VIEJA que la de A: reemplaza la fila de A.
	viejaB := muestraEstacionada(t, "m-b", ahoraPrueba.Add(-30*time.Hour))
	_, err = at.Registrar(e.ctx, viejaB)
	requiere(t, err)
	vivo, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.VehicleID != "m-b" || vivo.DedupKey != viejaB.DedupKey {
		t.Fatalf("u1 debía mostrar B: %+v", vivo)
	}
	// Y la de A, repetida de nuevo, no la desplaza (sin vaivén entre ciclos).
	_, err = at.Registrar(e.ctx, viejaA)
	requiere(t, err)
	vivo, err = e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.VehicleID != "m-b" {
		t.Fatalf("A desplazó a B: %+v", vivo)
	}
}

// Al cambiar el vehículo de la unidad con muestras de ambos, el evento repone la
// de B aunque su located_at sea menor que el de la fila de A.
func TestPosicionActualCambioDeVehiculoRepone(t *testing.T) {
	e := preparar(t)
	en := enlaces(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proyeccion(e))
	enlazar(t, e, "m-a", "u1")
	abierto(t, e, en, "e-b", "m-b", "veh-m-b", ahoraPrueba.Add(-48*time.Hour))
	for _, m := range []ingest.PosicionNormalizada{
		muestraEstacionada(t, "m-a", ahoraPrueba.Add(-time.Hour)),
		muestraEstacionada(t, "m-b", ahoraPrueba.Add(-60*time.Hour)),
	} {
		_, err := at.Registrar(e.ctx, m)
		requiere(t, err)
	}
	estado(t, e, en, "u1", "veh-m-b", ahoraPrueba.Add(-time.Minute))
	vivo, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.VehicleID != "m-b" {
		t.Fatalf("debía mostrar B: %+v", vivo)
	}
}

// Enlace cerrado (quitado): la unidad deja de mostrar la posición. La regla
// elegida: sin vehículo vigente no hay posición actual.
func TestPosicionActualEnlaceCerradoDejaDeMostrarse(t *testing.T) {
	e := preparar(t)
	en := enlaces(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proyeccion(e))
	enlazar(t, e, "m-a", "u1")
	_, err := at.Registrar(e.ctx, muestraEstacionada(t, "m-a", ahoraPrueba.Add(-time.Hour)))
	requiere(t, err)
	if !hayPosicion(e, "u1") {
		t.Fatal("antes de cerrar debía mostrarse")
	}
	cierre := ahoraPrueba.Add(-30 * time.Minute)
	requiere(t, enlaceEv(t, e, en, "e-m-a", "m-a", "veh-m-a", ahoraPrueba.Add(-48*time.Hour), &cierre, cierre))
	if hayPosicion(e, "u1") {
		t.Fatal("con el enlace cerrado la unidad no debe mostrar la posición")
	}
	// Una unidad soltada (activa=false) tampoco.
	enlazar(t, e, "m-c", "u2")
	_, err = at.Registrar(e.ctx, muestraEstacionada(t, "m-c", ahoraPrueba.Add(-time.Hour)))
	requiere(t, err)
	requiere(t, unidadEv(t, e, en, "u2", "veh-m-c", false, ahoraPrueba.Add(-time.Minute)))
	if hayPosicion(e, "u2") {
		t.Fatal("una unidad inactiva no debe mostrar posición")
	}
}

// Un viaje en curso que aparece DESPUÉS de la posición no se estampa sobre una
// muestra que puede tener días: viaje_id y cliente_id siguen en NULL tras el
// siguiente ciclo del polling.
func TestPosicionActualNoEstampaElViajeQueApareceDespues(t *testing.T) {
	e := preparar(t)
	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	vieja := muestraEstacionada(t, "m-park", ahoraPrueba.Add(-4*24*time.Hour))
	_, err := at.Registrar(e.ctx, vieja)
	requiere(t, err)
	abierto(t, e, en, "e1", "m-park", "veh-park", ahoraPrueba.Add(-time.Hour))
	estado(t, e, en, "u1", "veh-park", ahoraPrueba.Add(-time.Hour))
	vivo, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.ViajeID != nil || vivo.ClienteID != nil {
		t.Fatalf("aún no hay viaje: %+v", vivo)
	}

	viaje(t, e, proy, "v-nuevo", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u1")
	if _, err := at.Registrar(e.ctx, vieja); err != nil { // ciclo siguiente
		t.Fatal(err)
	}
	vivo, err = e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.ViajeID != nil || vivo.ClienteID != nil {
		t.Fatalf("no debía estampar viaje ni cliente: %+v %+v", vivo.ViajeID, vivo.ClienteID)
	}
	if !vivo.LocatedAt.Equal(vieja.LocatedAt) {
		t.Errorf("located_at retrocedió o cambió: %v", vivo.LocatedAt)
	}
}

// Una muestra más nueva del mismo vehículo sí avanza; una más vieja no retrocede.
func TestPosicionActualNoRetrocedeElMismoVehiculo(t *testing.T) {
	e := preparar(t)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	enlazar(t, e, "m-a", "u1")
	nueva := muestraEstacionada(t, "m-a", ahoraPrueba.Add(-time.Hour))
	vieja := muestraEstacionada(t, "m-a", ahoraPrueba.Add(-9*time.Hour))
	for _, m := range []ingest.PosicionNormalizada{nueva, vieja} {
		_, err := at.Registrar(e.ctx, m)
		requiere(t, err)
	}
	vivo, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.DedupKey != nueva.DedupKey {
		t.Fatalf("retrocedió: %+v", vivo)
	}
}

// La dirección: Interna la recibe, Cliente siempre null (y el valor nunca sale).
func TestDireccionSoloParaAudienciaInterna(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const (
		viajeID = "11111111-1111-4111-8111-111111111111"
		unidad  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
	)
	viaje(t, e, proy, viajeID, "EN_TRANSITO", "2026-12-03T11:00:00Z", unidad)
	enlazar(t, e, "m-park", unidad)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)
	_, err := at.Registrar(e.ctx, muestraEstacionada(t, "m-park", ahoraPrueba.Add(-3*24*time.Hour)))
	requiere(t, err)

	mux := http.NewServeMux()
	procesamiento.NuevaLectura(proy, e.store, e.version, nil).Routes(mux, autenticadorInterno{})
	pedir := func(token string) (int, string, procclient.PosicionesViaje) {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/viajes/"+viajeID+"/posiciones", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var res procclient.PosicionesViaje
		_ = json.Unmarshal(w.Body.Bytes(), &res)
		return w.Code, w.Body.String(), res
	}

	code, cuerpo, res := pedir("interno")
	if code != 200 || len(res.Posiciones) != 1 || res.Posiciones[0].Direccion == nil || *res.Posiciones[0].Direccion != direccionSintetica {
		t.Fatalf("Interna debía recibir la dirección: %d %s", code, cuerpo)
	}
	// Estado y velocidad siguen en la lectura; movimiento no se calcula aquí.
	if p := res.Posiciones[0]; p.EstadoVehiculo == nil || *p.EstadoVehiculo != "off" || p.Velocidad == nil || *p.Velocidad != 0 {
		t.Errorf("estado/velocidad: %+v", p)
	}
	if strings.Contains(cuerpo, "movimiento") {
		t.Errorf("tracking no calcula movimiento: %s", cuerpo)
	}

	code, cuerpo, res = pedir("cliente:c-" + viajeID)
	if code != 200 || len(res.Posiciones) != 1 {
		t.Fatalf("Cliente debía recibir la posición: %d %s", code, cuerpo)
	}
	if res.Posiciones[0].Direccion != nil || strings.Contains(cuerpo, "Sintetica") || !strings.Contains(cuerpo, `"direccion":null`) {
		t.Fatalf("Cliente nunca recibe la dirección (siempre null): %s", cuerpo)
	}
	// Un rol interno sin facultad sigue sin leer nada.
	if code, _, _ := pedir("reaccion"); code != 403 {
		t.Errorf("reaccion: %d, quería 403", code)
	}
}

// Sin dirección en la muestra: Interna recibe null.
func TestDireccionAusenteEsNull(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const (
		viajeID = "11111111-1111-4111-8111-111111111111"
		unidad  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
	)
	viaje(t, e, proy, viajeID, "EN_TRANSITO", "2026-12-03T11:00:00Z", unidad)
	enlazar(t, e, "100001", unidad)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)
	_, err := at.Registrar(e.ctx, normalizada(t, "100001", ahoraPrueba.Add(-time.Minute)))
	requiere(t, err)
	res, err := procesamiento.NuevaLectura(proy, e.store, e.version, nil).Listar(e.ctx, uuid.MustParse(viajeID))
	requiere(t, err)
	if len(res.Posiciones) != 1 || res.Posiciones[0].Direccion != nil {
		t.Fatalf("sin dirección debía ser null: %+v", res.Posiciones)
	}
}

// La migración 0008 es reaplicable, completa la dirección desde el payload y
// conserva los grants: la serie no recibe UPDATE de direccion.
func TestMigracionDireccion(t *testing.T) {
	e := preparar(t)
	mustExec(t, e.ctx, e.pool, `
		INSERT INTO procesamiento.posicion
		  (dedup_key, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, direccion, payload)
		VALUES ('k-dir', 'motive', 'unidad', 'v1', 19, -99, now(), now(), 'Sintetica 1', '{}')`)
	mustExec(t, e.ctx, e.pool, `
		UPDATE procesamiento.posicion_actual SET direccion = direccion WHERE false`)
	mustDeny(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET direccion = 'x'`,
		"permission denied for table posicion", "la serie no se reescribe: ni la dirección")

	// Filas previas a la columna: payload con dirección, columna vacía. posicion_actual
	// se completa (con el recorte de TrimSpace); la serie NO se reescribe.
	dbExec := func(sql string) {
		t.Helper()
		if _, err := e.admin.Exec(e.ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	dbExec(`INSERT INTO procesamiento.posicion (dedup_key, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, payload)
	        VALUES ('k-a', 'motive', 'unidad', 'v2', 1, 1, now(), now(), '{"current_location":{"current_location":"  Sintetica 2  "}}')`)
	pa := func(unidad, payload string) {
		dbExec(`INSERT INTO procesamiento.posicion_actual (unidad_id, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, payload, dedup_key)
		        VALUES ('` + unidad + `', 'motive', 'unidad', 'v', 1, 1, now(), now(), '` + payload + `', 'k-` + unidad + `')`)
	}
	pa("pa-a", `{"current_location":{"current_location":"  Sintetica 2  "}}`)
	pa("pa-t", `{"current_location":{"current_location":"\t\nSintetica 3\u00a0\r\n"}}`)
	pa("pa-b", `{"current_location":{"current_location":{"x":1}}}`)
	pa("pa-c", `{"current_location":{"current_location":"  \t "}}`)
	resolver := func(string) (migrate.Ejecutor, error) { return e.admin, nil }
	for i := 0; i < 2; i++ {
		if err := migrate.Aplicar(e.ctx, migrations.Modulo(), resolver); err != nil {
			t.Fatalf("aplicar %d: %v", i, err)
		}
	}
	dirDe := func(sql, k string) *string {
		var d *string
		requiere(t, e.admin.QueryRow(e.ctx, sql, k).Scan(&d))
		return d
	}
	dir := func(k string) *string {
		return dirDe(`SELECT direccion FROM procesamiento.posicion_actual WHERE unidad_id = $1`, k)
	}
	if d := dir("pa-a"); d == nil || *d != "Sintetica 2" {
		t.Errorf("pa-a: %v", d)
	}
	// Mismo recorte que strings.TrimSpace de ingest.
	if d := dir("pa-t"); d == nil || *d != strings.TrimSpace("\t\nSintetica 3\u00a0\r\n") {
		t.Errorf("pa-t: %v", d)
	}
	if dir("pa-b") != nil || dir("pa-c") != nil {
		t.Error("solo una cadena no vacía se completa desde el payload")
	}
	// La serie no se reescribe: la dirección de muestras viejas queda NULL.
	if d := dirDe(`SELECT direccion FROM procesamiento.posicion WHERE dedup_key = $1`, "k-a"); d != nil {
		t.Errorf("la migración no debe completar la serie: %v", d)
	}
	if d := dirDe(`SELECT direccion FROM procesamiento.posicion WHERE dedup_key = $1`, "k-dir"); d == nil || *d != "Sintetica 1" {
		t.Errorf("no debe pisar una dirección existente: %v", d)
	}
	// Los grants de 0002 y 0004 siguen tras reaplicar.
	mustExec(t, e.ctx, e.pool, `DELETE FROM procesamiento.posicion WHERE dedup_key = 'k-dir'`)
	mustDeny(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET direccion = 'x'`,
		"permission denied for table posicion", "tras reaplicar, la serie sigue sin UPDATE de direccion")
	mustExec(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET unidad_id = 'u' WHERE dedup_key = 'k-a'`)
}

// Ninguna dirección llega a los logs: ni en un ciclo normal, ni en el aviso de
// muestra repetida de otra unidad, ni cuando el almacén falla.
func TestLaDireccionNoLlegaALosLogs(t *testing.T) {
	e := preparar(t)
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	previo := slog.Default()
	slog.SetDefault(log) // el almacén y el despachador usan el logger global
	t.Cleanup(func() { slog.SetDefault(previo) })

	// La muestra pasa por el parser real de Motive, con la dirección en su sitio.
	crudo := `{"vehicles":[{"vehicle":{"id":900001,"number":"X-1","vin":"VIN0","current_location":
	  {"lat":10.5,"lon":-20.25,"bearing":1,"kph":0,"located_at":"2026-12-01T11:30:00Z","vehicle_state":"off",
	   "current_location":"` + direccionSintetica + `"}}}],"pagination":{"per_page":25,"page_no":1,"total":1}}`
	pos, _, err := ingest.ParsePolling([]byte(crudo))
	requiere(t, err)
	if len(pos) != 1 || pos[0].Direccion == nil || *pos[0].Direccion != direccionSintetica {
		t.Fatalf("el parser debía extraer la dirección: %+v", pos)
	}

	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	enlazar(t, e, "900001", "u-a")
	ciclo := func() {
		p, err := procesamiento.NuevoPolling(fuenteDe{pos}, at, time.Second, procesamiento.RelojFunc(func() time.Time { return ahoraPrueba }), e.version, log)
		requiere(t, err)
		ctx, cancel := context.WithCancel(e.ctx)
		p.Esperar = func(context.Context, time.Duration) error { cancel(); return ctx.Err() }
		p.Barrido = e.store.Barrer
		requiere(t, p.Run(ctx))
	}
	ciclo()
	estado(t, e, en, "u-b", "veh-900001", ahoraPrueba.Add(-time.Hour)) // otra unidad: el aviso de «otra unidad»
	ciclo()
	e.pool.Close() // el almacén falla: el error no debe traer la muestra
	ciclo()

	if buf.Len() == 0 {
		t.Fatal("la prueba no capturó ningún log")
	}
	// Las ramas que más cerca pasan de la muestra sí corrieron.
	for _, rama := range []string{"ciclo terminado", "muestra repetida de otra unidad", "error al registrar posiciones", "falló el barrido"} {
		if !strings.Contains(buf.String(), rama) {
			t.Fatalf("la prueba no ejercitó %q:\n%s", rama, buf.String())
		}
	}
	for _, prohibido := range []string{"Sintetica", "Ciudad Ejemplo", "10.5", "-20.25"} {
		if strings.Contains(buf.String(), prohibido) {
			t.Fatalf("el log contiene %q:\n%s", prohibido, buf.String())
		}
	}
}

type fuenteDe struct{ pos []ingest.PosicionNormalizada }

func (f fuenteDe) Posiciones(context.Context) ([]ingest.PosicionNormalizada, ingest.Omitidas, error) {
	return f.pos, ingest.Omitidas{}, nil
}

// Vehículo en disputa entre dos unidades activas: solo gana la de estado más
// reciente (unidad_en). Al soltarlo la ganadora, la otra lo recupera, pero su
// posición aparece en el siguiente ciclo del polling, no al instante: es el
// límite conocido de DEC-165 #4 (la reposición al soltar un vehículo no existe).
func TestPosicionActualVehiculoEnDisputaEntreDosUnidades(t *testing.T) {
	e := preparar(t)
	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	enlazar(t, e, "m-disputa", "u1")                                        // u1 desde hace 48 h
	estado(t, e, en, "u2", "veh-m-disputa", ahoraPrueba.Add(-24*time.Hour)) // u2 lo reclama después
	muestra := muestraEstacionada(t, "m-disputa", ahoraPrueba.Add(-2*time.Hour))
	_, err := at.Registrar(e.ctx, muestra)
	requiere(t, err)

	if !hayPosicion(e, "u2") {
		t.Fatal("u2 (estado más reciente) debía mostrar la posición")
	}
	if hayPosicion(e, "u1") {
		t.Fatal("u1 perdió la disputa y no debe mostrar la posición")
	}
	// El mismo resultado sin importar cuántas veces se repita la muestra.
	_, err = at.Registrar(e.ctx, muestra)
	requiere(t, err)
	if !hayPosicion(e, "u2") || hayPosicion(e, "u1") {
		t.Fatal("la repetición cambió al ganador")
	}

	// u2 suelta el vehículo: u1 vuelve a ser la única, pero sin reposición propia.
	requiere(t, unidadEv(t, e, en, "u2", "veh-m-disputa", false, ahoraPrueba.Add(-time.Hour)))
	if hayPosicion(e, "u2") {
		t.Fatal("u2 soltó el vehículo y no debe mostrar posición")
	}
	if hayPosicion(e, "u1") {
		t.Fatal("límite conocido: u1 aún no tiene fila hasta el siguiente ciclo")
	}
	_, err = at.Registrar(e.ctx, muestra) // el siguiente ciclo del polling
	requiere(t, err)
	if !hayPosicion(e, "u1") {
		t.Fatal("tras el siguiente ciclo u1 debía mostrar la posición")
	}
}

// reponerPosicionActual (eventos) contra el polling y contra otros eventos del
// mismo vehículo, todo a la vez, sobre unidades que se cruzan: sin errores (un
// deadlock de Postgres llegaría como error) y con el estado final correcto.
// Corre con -race.
func TestPosicionActualReponerConcurrenteConPolling(t *testing.T) {
	e := preparar(t)
	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	unidades := []string{"u1", "u2", "u3"}
	abierto(t, e, en, "e-conc", "m-conc", "veh-m-conc", ahoraPrueba.Add(-48*time.Hour))
	for i, u := range unidades { // las tres lo han tenido; u3 es la última
		estado(t, e, en, u, "veh-m-conc", ahoraPrueba.Add(-time.Duration(30-i)*time.Hour))
	}
	muestra := muestraEstacionada(t, "m-conc", ahoraPrueba.Add(-2*time.Hour))

	const vueltas = 15
	errs := make(chan error, 3*vueltas)
	for i := 0; i < vueltas; i++ {
		go func() { _, err := at.Registrar(e.ctx, muestra); errs <- err }()
		go func() { errs <- unidadEv(t, e, en, "u3", "veh-m-conc", true, ahoraPrueba.Add(-20*time.Hour)) }()
		go func() {
			errs <- enlaceEv(t, e, en, "e-conc", "m-conc", "veh-m-conc", ahoraPrueba.Add(-48*time.Hour), nil, ahoraPrueba.Add(-47*time.Hour))
		}()
	}
	for i := 0; i < 3*vueltas; i++ {
		requiere(t, <-errs)
	}
	if !hayPosicion(e, "u3") || hayPosicion(e, "u1") || hayPosicion(e, "u2") {
		t.Fatalf("solo u3 (estado más reciente) debía mostrar la posición: u1=%v u2=%v u3=%v",
			hayPosicion(e, "u1"), hayPosicion(e, "u2"), hayPosicion(e, "u3"))
	}
}
