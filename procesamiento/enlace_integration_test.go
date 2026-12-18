package procesamiento_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	eventosv1 "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/eventos/ai27/eventos/v1"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/migrate"
	platformpgxpool "github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func enlaces(e *entorno) *procesamiento.ProyeccionEnlace {
	return procesamiento.NuevaProyeccionEnlace(&platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol}, e.version).
		ConReloj(procesamiento.RelojFunc(func() time.Time { return ahoraPrueba }))
}

// t0 es el origen de los instantes de las pruebas; h(n) es t0 + n horas.
var t0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func h(n int) time.Time { return t0.Add(time.Duration(n) * time.Hour) }

// enlaceEv publica enlace_motive.cambiado con el JSON canónico del contrato.
// hasta nil = vigencia abierta. cambiado es el cambiado_en.
func enlaceEv(t *testing.T, e *entorno, p *procesamiento.ProyeccionEnlace, id, vehicle, vehiculo string, desde time.Time, hasta *time.Time, cambiado time.Time) error {
	t.Helper()
	m := &eventosv1.EnlaceMotiveCambiado{
		EnlaceId: id, Fuente: "motive", VehicleId: vehicle, VehiculoId: vehiculo,
		VigenteDesde: timestamppb.New(desde), Causa: "alta", CambiadoEn: timestamppb.New(cambiado),
	}
	if hasta != nil {
		m.VigenteHasta = timestamppb.New(*hasta)
	}
	b, err := protojson.Marshal(m)
	requiere(t, err)
	return p.Procesar(e.ctx, bus.Sobre{EventoID: uuid.NewString(), Tipo: procesamiento.TipoEnlaceMotive, Payload: b})
}

func unidadEv(t *testing.T, e *entorno, p *procesamiento.ProyeccionEnlace, id, vehiculo string, activa bool, cambiada time.Time) error {
	t.Helper()
	b, err := protojson.Marshal(&eventosv1.UnidadCambiada{UnidadId: id, VehiculoId: vehiculo, Activa: activa, CambiadaEn: timestamppb.New(cambiada)})
	requiere(t, err)
	return p.Procesar(e.ctx, bus.Sobre{EventoID: uuid.NewString(), Tipo: procesamiento.TipoUnidad, Payload: b})
}

func abierto(t *testing.T, e *entorno, p *procesamiento.ProyeccionEnlace, id, vehicle, vehiculo string, desde time.Time) {
	t.Helper()
	requiere(t, enlaceEv(t, e, p, id, vehicle, vehiculo, desde, nil, desde))
}

func estado(t *testing.T, e *entorno, p *procesamiento.ProyeccionEnlace, id, vehiculo string, cambiada time.Time) {
	t.Helper()
	requiere(t, unidadEv(t, e, p, id, vehiculo, true, cambiada))
}

// muestra normaliza una posición de Motive con located_at = en.
func muestra(t *testing.T, vehicle string, en time.Time) ingest.PosicionNormalizada {
	t.Helper()
	return normalizadaRecibida(t, vehicle, en, ahoraPrueba)
}

func normalizadaRecibida(t *testing.T, vehicle string, located, recibida time.Time) ingest.PosicionNormalizada {
	t.Helper()
	lat, lon := 10.5, -20.25
	n, err := ingest.Normalizar(ingest.Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: vehicle, Number: "N-" + vehicle, VIN: "VIN-" + vehicle,
		Lat: &lat, Lon: &lon, LocatedAt: located, ReceivedAt: recibida, Payload: []byte(`{"sintetico":true}`),
	})
	requiere(t, err)
	return n
}

// unidadDe registra la muestra y devuelve la unidad con la que quedó en la serie.
func unidadDe(t *testing.T, e *entorno, at *procesamiento.Atribuidor, n ingest.PosicionNormalizada) string {
	t.Helper()
	_, err := at.Registrar(e.ctx, n)
	requiere(t, err)
	return unidadGuardada(t, e, n.DedupKey)
}

func unidadGuardada(t *testing.T, e *entorno, dedup string) string {
	t.Helper()
	var u sql.NullString
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT unidad_id FROM procesamiento.posicion WHERE dedup_key = $1`, dedup).Scan(&u))
	return u.String
}

func esperar(t *testing.T, nombre, quiere, got string) {
	t.Helper()
	if got != quiere {
		t.Errorf("%s: unidad %q, quería %q", nombre, got, quiere)
	}
}

// Atribución por enlace y unidad en el instante de la muestra (located_at, no received_at).
func TestAtribucionPorEnlaceYUnidadEnT(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	abierto(t, e, en, "e1", "m1", "veh-X", h(1))
	estado(t, e, en, "u1", "veh-X", h(1))

	esperar(t, "después del enlace", "u1", unidadDe(t, e, at, muestra(t, "m1", h(2))))
	// recibida mucho después de todo: manda located_at.
	esperar(t, "anterior al primer enlace (recibida hoy)", "", unidadDe(t, e, at, normalizadaRecibida(t, "m1", h(0), h(500))))
	esperar(t, "vehículo de Motive sin enlace ni dispositivo", "", unidadDe(t, e, at, muestra(t, "otro", h(2))))
}

// Cambio de enlace: la muestra antigua conserva el vehículo viejo y la nueva sigue el enlace nuevo.
func TestCambioDeEnlace(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	estado(t, e, en, "uX", "veh-X", h(0))
	estado(t, e, en, "uY", "veh-Y", h(0))
	// PUT: cierre del viejo y apertura del nuevo, con hasta == desde. Llega primero la apertura.
	requiere(t, enlaceEv(t, e, en, "nuevo", "m1", "veh-Y", h(10), nil, h(10)))
	requiere(t, enlaceEv(t, e, en, "viejo", "m1", "veh-X", h(1), nil, h(1)))
	// Con la apertura sola no hay traslape; con el viejo abierto aún (cierre sin llegar) sí.
	esperar(t, "traslape: gana el vigente_desde más reciente", "uY", unidadDe(t, e, at, muestra(t, "m1", h(11))))
	hasta := h(10)
	requiere(t, enlaceEv(t, e, en, "viejo", "m1", "veh-X", h(1), &hasta, h(10)))

	esperar(t, "antes del cambio", "uX", unidadDe(t, e, at, muestra(t, "m1", h(5))))
	esperar(t, "justo en vigente_hasta (excluyente)", "uY", unidadDe(t, e, at, muestra(t, "m1", h(10))))
	esperar(t, "un instante antes", "uX", unidadDe(t, e, at, muestra(t, "m1", h(10).Add(-time.Second))))
}

// Una unidad que cambia de vehículo: el vehículo anterior queda sin unidad.
func TestUnidadCambiaDeVehiculo(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	abierto(t, e, en, "e2", "m2", "veh-Y", h(0))
	estado(t, e, en, "u1", "veh-X", h(0))
	estado(t, e, en, "u1", "veh-Y", h(5)) // u1 pasa de X a Y

	esperar(t, "X antes del cambio", "u1", unidadDe(t, e, at, muestra(t, "m1", h(2))))
	esperar(t, "X después: sin unidad", "", unidadDe(t, e, at, muestra(t, "m1", h(6))))
	esperar(t, "Y antes del cambio", "", unidadDe(t, e, at, muestra(t, "m2", h(2))))
	esperar(t, "Y después", "u1", unidadDe(t, e, at, muestra(t, "m2", h(6))))

	// Una unidad inactiva deja de ser la vigente.
	requiere(t, unidadEv(t, e, en, "u1", "veh-Y", false, h(8)))
	esperar(t, "inactiva", "", unidadDe(t, e, at, muestra(t, "m2", h(9))))
}

// Dos unidades con el mismo vehículo: gana la de cambiada_en más reciente y, si
// empatan, la unidad_id mayor.
func TestDosUnidadesMismoVehiculoDesempate(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	estado(t, e, en, "uA", "veh-X", h(1))
	esperar(t, "una sola", "uA", unidadDe(t, e, at, muestra(t, "m1", h(2))))
	estado(t, e, en, "uB", "veh-X", h(3)) // el evento de A (que lo suelta) no llegó
	esperar(t, "gana la más reciente", "uB", unidadDe(t, e, at, muestra(t, "m1", h(4))))
	esperar(t, "antes de B sigue A", "uA", unidadDe(t, e, at, muestra(t, "m1", h(2).Add(time.Minute))))
	// Empate exacto en cambiada_en: gana la unidad_id mayor.
	estado(t, e, en, "uC", "veh-X", h(6))
	estado(t, e, en, "uD", "veh-X", h(6))
	esperar(t, "empate: unidad_id mayor", "uD", unidadDe(t, e, at, muestra(t, "m1", h(7))))
}

// Eventos desordenados y repetidos dan el mismo resultado que en orden.
func TestEventosDesordenadosYRepetidos(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	hasta := h(10)
	// El cierre llega antes que la apertura original (cambiado_en menor): la fila abierta vieja se descarta.
	requiere(t, enlaceEv(t, e, en, "e1", "m1", "veh-X", h(1), &hasta, h(10)))
	abierto(t, e, en, "e1", "m1", "veh-X", h(1))
	abierto(t, e, en, "e1", "m1", "veh-X", h(1)) // republicada
	var cerradas int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.enlace_motive WHERE enlace_id = 'e1' AND vigente_hasta IS NOT NULL`).Scan(&cerradas))
	if cerradas != 1 {
		t.Fatalf("la vigencia cerrada se reabrió o se duplicó: %d", cerradas)
	}
	// Estados en orden inverso y repetidos.
	estado(t, e, en, "u1", "veh-Y", h(5))
	estado(t, e, en, "u1", "veh-X", h(0))
	estado(t, e, en, "u1", "veh-X", h(0))
	estado(t, e, en, "u1", "veh-Y", h(5))
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.unidad_estado`).Scan(&n))
	if n != 2 {
		t.Fatalf("estados guardados = %d, quería 2", n)
	}
	esperar(t, "con el primer estado", "u1", unidadDe(t, e, at, muestra(t, "m1", h(2))))
	esperar(t, "tras el segundo estado", "", unidadDe(t, e, at, muestra(t, "m1", h(6))))
	esperar(t, "tras el cierre del enlace", "", unidadDe(t, e, at, muestra(t, "m1", h(11))))

	// El mismo evento_id entregado dos veces es no-op por el inbox.
	sobre := bus.Sobre{EventoID: uuid.NewString(), Tipo: procesamiento.TipoUnidad}
	sobre.Payload, _ = protojson.Marshal(&eventosv1.UnidadCambiada{UnidadId: "u9", VehiculoId: "veh-Z", Activa: true, CambiadaEn: timestamppb.New(h(1))})
	for i := 0; i < 2; i++ {
		requiere(t, en.Procesar(e.ctx, sobre))
	}
}

// Una muestra anterior al primer estado de la unidad queda sin unidad.
func TestMuestraAnteriorAlPrimerEstado(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	estado(t, e, en, "u1", "veh-X", h(5))
	esperar(t, "enlazada pero antes del primer estado", "", unidadDe(t, e, at, muestra(t, "m1", h(3))))
	esperar(t, "desde el primer estado", "u1", unidadDe(t, e, at, muestra(t, "m1", h(5))))
}

// Sin respaldo por dispositivo: un vehículo sin enlace queda sin unidad y se
// atribuye solo cuando llegan el enlace y la unidad (DEC-163).
func TestSinEnlaceNoSeAtribuyePorOtraVia(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	m := muestra(t, "m1", h(6))
	esperar(t, "sin enlace", "", unidadDe(t, e, at, m))
	abierto(t, e, en, "e1", "m1", "veh-X", h(2))
	estado(t, e, en, "u1", "veh-X", h(2))
	esperar(t, "al llegar el enlace se completa", "u1", unidadGuardada(t, e, m.DedupKey))
}

// Reatribución al llegar el enlace y el estado después de las muestras, y nunca
// sobre una posición que ya tenía unidad (DEC-163 #8).
func TestReatribucionAlLlegarEnlace(t *testing.T) {
	e := preparar(t)
	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	m1, m2, m3 := muestra(t, "m1", h(2)), muestra(t, "m1", h(4)), muestra(t, "m1", h(1))
	for _, m := range []ingest.PosicionNormalizada{m1, m2, m3} {
		esperar(t, "nace sin unidad", "", unidadDe(t, e, at, m))
	}

	abierto(t, e, en, "e1", "m1", "veh-X", h(2)) // solo enlace: sin unidad todavía
	esperar(t, "solo enlace", "", unidadGuardada(t, e, m1.DedupKey))
	estado(t, e, en, "u1", "veh-X", h(3))
	esperar(t, "m1 (h2) es anterior al estado: sigue sin unidad", "", unidadGuardada(t, e, m1.DedupKey))
	esperar(t, "m2 (h4) se completó", "u1", unidadGuardada(t, e, m2.DedupKey))
	esperar(t, "m3 (h1) anterior al enlace: sin unidad", "", unidadGuardada(t, e, m3.DedupKey))

	// DEC-165 #4: el estado de la unidad repone su posición actual con la última
	// muestra del vehículo (m2, h4), sin esperar a que el polling la repita.
	if vivo, err := e.store.PosicionVigente(e.ctx, "u1"); err != nil || vivo.DedupKey != m2.DedupKey {
		t.Fatalf("el estado debía reponer la posición actual con m2: %+v, %v", vivo, err)
	}
	got, err := at.Registrar(e.ctx, m2)
	requiere(t, err)
	if !got.Duplicada || got.NoAtribuida {
		t.Fatalf("repetición: %+v", got)
	}
	vivo, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.DedupKey != m2.DedupKey {
		t.Errorf("posicion_actual = %+v", vivo)
	}

	// Cambiar el enlace o la unidad no reescribe lo que ya tenía unidad.
	requiere(t, enlaceEv(t, e, en, "e2", "m1", "veh-Y", h(3), nil, h(20)))
	estado(t, e, en, "u2", "veh-Y", h(3))
	esperar(t, "m2 conserva u1", "u1", unidadGuardada(t, e, m2.DedupKey))
	for i := 0; i < 2; i++ { // y repetirla tampoco la cambia ni la proyecta a otra unidad
		_, err = at.Registrar(e.ctx, m2)
		requiere(t, err)
		esperar(t, "m2 repetida", "u1", unidadGuardada(t, e, m2.DedupKey))
	}
}

// Reatribución cuando el ENLACE llega al último: el roster ya estaba, las
// muestras se guardaron sin unidad y el enlace las completa. Y una vigencia
// cerrada excluye su fin (quitado).
func TestReatribucionAlLlegarEnlaceDespuesDelRoster(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	estado(t, e, en, "u1", "veh-X", h(0))
	antes, despues := muestra(t, "m4", h(2)), muestra(t, "m4", h(8))
	unidadDe(t, e, at, antes)
	unidadDe(t, e, at, despues)
	hasta := h(5)
	requiere(t, enlaceEv(t, e, en, "e1", "m4", "veh-X", h(1), &hasta, h(5))) // llega ya cerrado
	esperar(t, "dentro de [desde, hasta)", "u1", unidadGuardada(t, e, antes.DedupKey))
	esperar(t, "después del fin", "", unidadGuardada(t, e, despues.DedupKey))
	esperar(t, "justo en vigente_hasta (excluyente)", "", unidadDe(t, e, at, muestra(t, "m4", h(5))))
	esperar(t, "un instante antes de vigente_hasta", "u1", unidadDe(t, e, at, muestra(t, "m4", h(5).Add(-time.Second))))
}

// Las proyecciones nuevas son estado: la purga de 90 días no las toca.
func TestPurgaNoTocaProyeccionesDeEnlace(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	estado(t, e, en, "u1", "veh-X", h(0))
	vieja := ahoraPrueba.Add(-200 * 24 * time.Hour)
	_, err := at.Registrar(e.ctx, normalizadaRecibida(t, "m1", vieja, vieja))
	requiere(t, err)
	borradas, err := e.store.PurgarPosiciones(e.ctx)
	requiere(t, err)
	if borradas != 1 {
		t.Fatalf("la purga borró %d", borradas)
	}
	for _, tabla := range []string{"enlace_motive", "unidad_estado", "vehiculo_visto"} {
		var n int
		requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.`+tabla).Scan(&n))
		if n != 1 {
			t.Errorf("%s: %d filas tras la purga, quería 1", tabla, n)
		}
	}
}

// Migración reaplicable y privilegios de lo nuevo.
func TestMigracionEnlaceReaplicableConGrants(t *testing.T) {
	e := preparar(t)
	resolver := func(string) (migrate.Ejecutor, error) { return e.admin, nil }
	for i := 0; i < 3; i++ {
		requiere(t, migrate.Aplicar(e.ctx, migrations.Modulo(), resolver))
	}
	mustExec(t, e.ctx, e.pool, `INSERT INTO procesamiento.enlace_motive VALUES ('x','motive','m','v',now(),NULL,'alta',now())`)
	mustExec(t, e.ctx, e.pool, `UPDATE procesamiento.enlace_motive SET vigente_hasta = now()`)
	mustExec(t, e.ctx, e.pool, `INSERT INTO procesamiento.unidad_estado VALUES ('u','v',true,now())`)
	mustExec(t, e.ctx, e.pool, `INSERT INTO procesamiento.vehiculo_visto VALUES ('motive','m',NULL,NULL,now(),now())`)
	mustExec(t, e.ctx, e.pool, `UPDATE procesamiento.vehiculo_visto SET ultima_muestra_en = now()`)
	mustExec(t, e.ctx, e.pool, `SELECT procesamiento.unidad_en('motive','m',now())`)
	mustDeny(t, e.ctx, e.pool, `DELETE FROM procesamiento.enlace_motive`, "permission denied for table enlace_motive", "el enlace no se borra")
	mustDeny(t, e.ctx, e.pool, `DELETE FROM procesamiento.unidad_estado`, "permission denied for table unidad_estado", "la secuencia no se borra")
	mustDeny(t, e.ctx, e.pool, `UPDATE procesamiento.unidad_estado SET activa = false`, "permission denied for table unidad_estado", "un estado no se reescribe")
	mustDeny(t, e.ctx, e.pool, `DELETE FROM procesamiento.vehiculo_visto`, "permission denied for table vehiculo_visto", "lo visto no se borra")
	// Reaplicar no quitó los grants de los archivos anteriores (0002, 0003 y 0004).
	mustExec(t, e.ctx, e.pool, `INSERT INTO procesamiento.posicion (dedup_key, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, payload) VALUES ('kk','motive','unidad','m',1,1,now(),now(),'{}')`)
	mustExec(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET unidad_id = 'u' WHERE dedup_key = 'kk'`)
	mustExec(t, e.ctx, e.pool, `INSERT INTO procesamiento.unidad_viaje (viaje_id, cliente_id, estado, creado_en, estado_en) VALUES ('v','c','APROBADO',now(),now())`)
	// La función no queda abierta a PUBLIC.
	var publica bool
	requiere(t, e.admin.QueryRow(e.ctx, `SELECT has_function_privilege('public', 'procesamiento.unidad_en(text,text,timestamptz)', 'EXECUTE')`).Scan(&publica))
	if publica {
		t.Error("unidad_en es ejecutable por PUBLIC")
	}
}

// Ruta GET /api/v1/vehiculos-motive/sin-enlazar de punta a punta: lista de lo
// recibido sin enlace vigente, cursor, roles y un vehículo que se enlaza y sale.
func TestVehiculosSinEnlazarDePuntaAPunta(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	for _, v := range []string{"m3", "m1", "m2"} {
		_, err := at.Registrar(e.ctx, muestra(t, v, h(1)))
		requiere(t, err)
	}
	// m1 se vuelve a ver más tarde: primera y última muestra son received_at.
	_, err := at.Registrar(e.ctx, normalizadaRecibida(t, "m1", h(2), ahoraPrueba.Add(time.Hour)))
	requiere(t, err)

	mux := http.NewServeMux()
	procesamiento.NuevaLecturaSinEnlazar(e.store, nil).Routes(mux, autenticadorRoles{})
	pedir := func(rol, cursor string) (int, struct {
		Items []struct {
			VehicleID string  `json:"vehicle_id"`
			Number    *string `json:"number"`
			VIN       *string `json:"vin"`
			Primera   string  `json:"primera_muestra_en"`
			Ultima    string  `json:"ultima_muestra_en"`
		} `json:"items"`
		Cursor *string `json:"cursor_siguiente"`
	}) {
		url := "/api/v1/vehiculos-motive/sin-enlazar"
		if cursor != "" {
			url += "?cursor=" + cursor
		}
		r := httptest.NewRequest(http.MethodGet, url, nil)
		r.Header.Set("Authorization", "Bearer "+rol)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var cuerpo struct {
			Items []struct {
				VehicleID string  `json:"vehicle_id"`
				Number    *string `json:"number"`
				VIN       *string `json:"vin"`
				Primera   string  `json:"primera_muestra_en"`
				Ultima    string  `json:"ultima_muestra_en"`
			} `json:"items"`
			Cursor *string `json:"cursor_siguiente"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &cuerpo)
		return w.Code, cuerpo
	}

	code, p := pedir("administrador", "")
	if code != 200 || len(p.Items) != 3 || p.Cursor != nil {
		t.Fatalf("lista inicial: %d %+v", code, p)
	}
	if p.Items[0].VehicleID != "m1" || p.Items[1].VehicleID != "m2" || p.Items[2].VehicleID != "m3" {
		t.Errorf("orden por vehicle_id: %+v", p.Items)
	}
	if p.Items[0].Number == nil || *p.Items[0].Number != "N-m1" || *p.Items[0].VIN != "VIN-m1" {
		t.Errorf("number/vin: %+v", p.Items[0])
	}
	if p.Items[0].Primera != ahoraPrueba.Format(time.RFC3339) || p.Items[0].Ultima != ahoraPrueba.Add(time.Hour).Format(time.RFC3339) {
		t.Errorf("marcas received_at de m1: %s .. %s", p.Items[0].Primera, p.Items[0].Ultima)
	}

	// Roles y audiencias.
	for rol, quiere := range map[string]int{
		"coordinador": 200, "jefe_operativo": 200, "monitorista": 403, "supervisor": 403, "ejecutivo": 403,
		"reaccion": 403, "cotizacion": 403, "cliente": 403, "rol-nuevo": 403,
	} {
		if code, _ := pedir(rol, ""); code != quiere {
			t.Errorf("rol %s: %d, quería %d", rol, code, quiere)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "/api/v1/vehiculos-motive/sin-enlazar", nil)
	if w := httptest.NewRecorder(); func() int { mux.ServeHTTP(w, r); return w.Code }() != 401 {
		t.Error("sin token debía dar 401")
	}
	if code, _ := pedir("administrador", "!!no-es-base64!!"); code != 400 {
		t.Errorf("cursor inválido: %d, quería 400", code)
	}

	// m1 se enlaza: deja de aparecer; al cerrarse el enlace vuelve (vigente AHORA).
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	if _, p := pedir("administrador", ""); len(p.Items) != 2 || p.Items[0].VehicleID != "m2" {
		t.Errorf("tras enlazar m1: %+v", p.Items)
	}
	hasta := ahoraPrueba.Add(-time.Minute)
	requiere(t, enlaceEv(t, e, en, "e1", "m1", "veh-X", h(0), &hasta, ahoraPrueba))
	if _, p := pedir("administrador", ""); len(p.Items) != 3 || p.Items[0].VehicleID != "m1" {
		t.Errorf("tras cerrar el enlace de m1: %+v", p.Items)
	}
}

// El cursor recorre más de una página sin repetir ni saltar vehículos.
func TestVehiculosSinEnlazarPaginaConCursor(t *testing.T) {
	e := preparar(t)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	const total = 105 // la página es de 100
	for i := 0; i < total; i++ {
		_, err := at.Registrar(e.ctx, muestra(t, "m"+string(rune('0'+i/100))+string(rune('0'+(i/10)%10))+string(rune('0'+i%10)), h(1)))
		requiere(t, err)
	}
	mux := http.NewServeMux()
	procesamiento.NuevaLecturaSinEnlazar(e.store, nil).Routes(mux, autenticadorRoles{})
	vistos, cursor := map[string]bool{}, ""
	for pagina := 0; pagina < 5; pagina++ {
		url := "/api/v1/vehiculos-motive/sin-enlazar"
		if cursor != "" {
			url += "?cursor=" + cursor
		}
		r := httptest.NewRequest(http.MethodGet, url, nil)
		r.Header.Set("Authorization", "Bearer administrador")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var cuerpo struct {
			Items []struct {
				VehicleID string `json:"vehicle_id"`
			} `json:"items"`
			Cursor *string `json:"cursor_siguiente"`
		}
		requiere(t, json.Unmarshal(w.Body.Bytes(), &cuerpo))
		for _, it := range cuerpo.Items {
			if vistos[it.VehicleID] {
				t.Fatalf("repetido: %s", it.VehicleID)
			}
			vistos[it.VehicleID] = true
		}
		if cuerpo.Cursor == nil {
			break
		}
		cursor = *cuerpo.Cursor
	}
	if len(vistos) != total {
		t.Fatalf("vistos %d de %d", len(vistos), total)
	}
}

// autenticadorRoles: el token es el rol; "cliente" lleva audiencia Cliente.
type autenticadorRoles struct{}

func (autenticadorRoles) VerifyToken(_ context.Context, t string) (*auth.Claims, error) {
	if t == "cliente" {
		return &auth.Claims{Subject: "c", Rol: "cliente", TenantID: "t", Audiencia: auth.AudienciaCliente}, nil
	}
	return &auth.Claims{Subject: "s", Rol: t, Audiencia: auth.AudienciaInterno}, nil
}

// Con el mismo cambiado_en, la vigencia cerrada gana a la abierta sin importar el
// orden de llegada, y la abierta no reabre la cerrada.
func TestMismoCambiadoEnGanaLaCerrada(t *testing.T) {
	for nombre, cerradaPrimero := range map[string]bool{"abierta primero": false, "cerrada primero": true} {
		t.Run(nombre, func(t *testing.T) {
			e := preparar(t)
			en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
			estado(t, e, en, "u1", "veh-X", h(0))
			hasta := h(5)
			abrir := func() { requiere(t, enlaceEv(t, e, en, "e1", "m1", "veh-X", h(1), nil, h(5))) }
			cerrar := func() { requiere(t, enlaceEv(t, e, en, "e1", "m1", "veh-X", h(1), &hasta, h(5))) }
			if cerradaPrimero {
				cerrar()
				abrir()
			} else {
				abrir()
				cerrar()
			}
			var cerrada bool
			requiere(t, e.pool.QueryRow(e.ctx, `SELECT vigente_hasta IS NOT NULL FROM procesamiento.enlace_motive WHERE enlace_id = 'e1'`).Scan(&cerrada))
			if !cerrada {
				t.Fatal("la vigencia abierta pisó a la cerrada con el mismo cambiado_en")
			}
			esperar(t, "dentro de la vigencia", "u1", unidadDe(t, e, at, muestra(t, "m1", h(3))))
			esperar(t, "después del cierre", "", unidadDe(t, e, at, muestra(t, "m1", h(6))))
		})
	}
}

// Ingesta concurrente con la llegada de una unidad. Solo se siembra el enlace: la
// unidad llega DURANTE la ingesta y rige desde la primera muestra, así que toda
// muestra debe acabar en uA. Las guardadas antes del evento las completa
// reatribuir; las que la carrera deja sin unidad, el barrido. No se acepta NULL
// ni otra unidad: sin ambos mecanismos esta prueba falla.
func TestIngestaConcurrenteConEvento(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	const previas, concurrentes = 20, 40
	minuto := func(i int) time.Time { return h(1).Add(time.Duration(i) * time.Minute) }
	for i := 0; i < previas; i++ {
		esperar(t, "previa sin unidad", "", unidadDe(t, e, at, muestra(t, "m1", minuto(i))))
	}

	errs := make(chan error, concurrentes+1)
	go func() { errs <- unidadEv(t, e, en, "uA", "veh-X", true, h(0)) }()
	for i := previas; i < previas+concurrentes; i++ {
		go func() {
			_, err := at.Registrar(e.ctx, muestra(t, "m1", minuto(i)))
			errs <- err
		}()
	}
	for i := 0; i < concurrentes+1; i++ {
		requiere(t, <-errs)
	}
	_, err := e.store.Barrer(e.ctx) // el final de un ciclo de polling
	requiere(t, err)

	var filas int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.posicion`).Scan(&filas))
	if filas != previas+concurrentes {
		t.Fatalf("filas = %d, quería %d", filas, previas+concurrentes)
	}
	for i := 0; i < previas+concurrentes; i++ {
		esperar(t, fmt.Sprintf("muestra %d", i), "uA", unidadGuardada(t, e, muestra(t, "m1", minuto(i)).DedupKey))
	}
}

// La carrera, sin azar: Resolver devuelve NULL, el evento de la unidad confirma
// (reatribuir no ve la fila, aún no insertada) y después se guarda la muestra.
// Solo el barrido la completa; luego el polling repite la muestra y DT-38 corrige
// posicion_actual.
func TestBarridoCierraLaCarreraIngestaEvento(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	n := muestra(t, "m1", h(1))

	u, err := en.Resolver(e.ctx, n.Fuente, n.VehicleID, n.LocatedAt)
	requiere(t, err)
	if u != nil {
		t.Fatalf("antes del evento la unidad debía ser nula, es %q", *u)
	}
	estado(t, e, en, "uA", "veh-X", h(0)) // el evento confirma entre Resolver y el insert
	_, err = e.store.RegistrarPosicion(e.ctx, procesamiento.Posicion{PosicionNormalizada: n})
	requiere(t, err)
	esperar(t, "tras la carrera", "", unidadGuardada(t, e, n.DedupKey))

	// uA ya muestra la muestra desde el insert (DEC-165 #4). xmin identifica la
	// versión de la fila: si el barrido la reescribe, cambia.
	versionPA := func() string {
		var x string
		requiere(t, e.pool.QueryRow(e.ctx, `SELECT xmin::text FROM procesamiento.posicion_actual WHERE unidad_id = 'uA'`).Scan(&x))
		return x
	}
	antes := versionPA()
	completadas, err := e.store.Barrer(e.ctx)
	requiere(t, err)
	if completadas != 1 {
		t.Fatalf("el barrido completó %d, quería 1", completadas)
	}
	esperar(t, "tras el barrido", "uA", unidadGuardada(t, e, n.DedupKey))
	if despues := versionPA(); despues != antes {
		t.Fatalf("el barrido reescribió posicion_actual (xmin %s -> %s)", antes, despues)
	}
	if vivo, err := e.store.PosicionVigente(e.ctx, "uA"); err != nil || vivo.DedupKey != n.DedupKey {
		t.Fatalf("posicion_actual de uA tras el barrido: %+v, %v", vivo, err)
	}

	// El polling repite la última muestra de un vehículo detenido (DT-38).
	got, err := at.Registrar(e.ctx, n)
	requiere(t, err)
	if !got.Duplicada {
		t.Fatalf("quería duplicada: %+v", got)
	}
	vivo, err := e.store.PosicionVigente(e.ctx, "uA")
	requiere(t, err)
	if vivo.DedupKey != n.DedupKey {
		t.Fatalf("posicion_actual = %q, quería %q", vivo.DedupKey, n.DedupKey)
	}
}

// El barrido no reescribe lo atribuido (aunque hoy otra unidad sea la vigente) ni
// toca muestras recibidas fuera de VentanaBarrido.
func TestBarridoRespetaAtribuidasYVentana(t *testing.T) {
	e := preparar(t)
	en := enlaces(e)
	abierto(t, e, en, "e1", "m1", "veh-X", h(0))
	estado(t, e, en, "uA", "veh-X", h(0))
	guardar := func(located, recibida time.Time, unidad *string) string {
		n := normalizadaRecibida(t, "m1", located, recibida)
		_, err := e.store.RegistrarPosicion(e.ctx, procesamiento.Posicion{PosicionNormalizada: n, UnidadID: unidad})
		requiere(t, err)
		return n.DedupKey
	}
	otra := "uOtra"
	dentro := guardar(h(1), ahoraPrueba.Add(-procesamiento.VentanaBarrido+time.Minute), nil)
	fuera := guardar(h(2), ahoraPrueba.Add(-procesamiento.VentanaBarrido-time.Minute), nil)
	atribuida := guardar(h(3), ahoraPrueba, &otra)
	// Vehículo sin enlace dentro de la ventana: unidad_en da NULL y Barrer no debe
	// tocarla ni contarla (el filtro IS NOT NULL, no solo el SET).
	n := normalizadaRecibida(t, "m-sin-enlace", h(1), ahoraPrueba)
	_, err := e.store.RegistrarPosicion(e.ctx, procesamiento.Posicion{PosicionNormalizada: n})
	requiere(t, err)
	sinEnlace := n.DedupKey

	completadas, err := e.store.Barrer(e.ctx)
	requiere(t, err)
	if completadas != 1 {
		t.Fatalf("completó %d, quería 1", completadas)
	}
	esperar(t, "dentro de la ventana", "uA", unidadGuardada(t, e, dentro))
	esperar(t, "fuera de la ventana", "", unidadGuardada(t, e, fuera))
	esperar(t, "ya atribuida", "uOtra", unidadGuardada(t, e, atribuida))
	esperar(t, "vehículo sin enlace", "", unidadGuardada(t, e, sinEnlace))

	if completadas, err = e.store.Barrer(e.ctx); err != nil || completadas != 0 {
		t.Fatalf("segunda pasada: %d, %v; idempotente quería 0", completadas, err)
	}
}

// capturaHandler es un bus.Subscriber que solo guarda el handler de Suscribir.
type capturaHandler struct{ h bus.Handler }

func (c *capturaHandler) Subscribe(_ string, _ bus.Sensibilidad, _ []string, h bus.Handler) (worker.Worker, error) {
	c.h = h
	return nil, nil
}

func handlerDe(t *testing.T, v *procesamiento.ProyeccionAsignacion, en *procesamiento.ProyeccionEnlace) bus.Handler {
	t.Helper()
	c := &capturaHandler{}
	_, err := procesamiento.Suscribir(c, v, en, procesamiento.NuevaProyeccionParametro(nil))
	requiere(t, err)
	return c.h
}

// Un error transitorio (base no disponible, viaje aún no proyectado) se devuelve:
// el bus lo reintenta y, agotado, lo manda a cuarentena. No se acusa.
func TestErrorTransitorioSeReintenta(t *testing.T) {
	e := preparar(t)
	manejar := handlerDe(t, proyeccion(e), enlaces(e))
	cambio := bus.Sobre{EventoID: uuid.NewString(), Tipo: "viaje.estado_cambiado",
		Payload: []byte(`{"viaje_id":"v-nuevo","a_estado":"EN_TRANSITO","cambiado_en":"2026-12-03T20:00:00Z"}`)}
	if err := manejar(e.ctx, cambio); !errors.Is(err, procesamiento.ErrViajeDesconocido) {
		t.Fatalf("viaje sin viaje.creado: error %v, quería ErrViajeDesconocido", err)
	}

	e.pool.Close() // la base deja de estar disponible
	valido := bus.Sobre{EventoID: uuid.NewString(), Tipo: procesamiento.TipoUnidad,
		Payload: []byte(`{"unidad_id":"u1","vehiculo_id":"veh-X","activa":true,"cambiada_en":"2026-12-01T00:00:00Z"}`)}
	err := manejar(e.ctx, valido)
	if err == nil || errors.Is(err, procesamiento.ErrPayloadInvalido) || errors.Is(err, procesamiento.ErrTipoNoSoportado) {
		t.Fatalf("base caída: error %v, quería un error transitorio (no acusado)", err)
	}
}

// DEC-170: la reentrega del polling de un vehículo detenido, ahora con un
// payload distinto (como llegaría por webhook), comparte llave y cae en el
// camino de duplicado de DT-38: completa unidad y posicion_actual.
func TestDuplicadoConOtroPayloadCompletaUnidad(t *testing.T) {
	e := preparar(t)
	en, at := enlaces(e), procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	primera := muestra(t, "m1", h(4)) // polling, sin enlace: nace sin unidad
	esperar(t, "nace sin unidad", "", unidadDe(t, e, at, primera))
	abierto(t, e, en, "e1", "m1", "veh-X", h(2))
	lat, lon := 10.5, -20.25
	otra, err := ingest.Normalizar(ingest.Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "m1", Lat: &lat, Lon: &lon, LocatedAt: h(4),
		ReceivedAt: ahoraPrueba, Payload: []byte(`{"id":"evt-sintetico","speed":0}`),
	})
	requiere(t, err)
	if otra.DedupKey != primera.DedupKey {
		t.Fatal("el payload distinto no debe cambiar la llave")
	}
	estado(t, e, en, "u1", "veh-X", h(3)) // la unidad llega después de la primera copia
	got, err := at.Registrar(e.ctx, otra)
	requiere(t, err)
	if !got.Duplicada {
		t.Fatalf("debía ser duplicada: %+v", got)
	}
	esperar(t, "el duplicado completa la unidad", "u1", unidadGuardada(t, e, primera.DedupKey))
	if vivo, err := e.store.PosicionVigente(e.ctx, "u1"); err != nil || vivo.DedupKey != primera.DedupKey {
		t.Errorf("posicion_actual = %+v, %v", vivo, err)
	}
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.posicion WHERE vehicle_id = 'm1'`).Scan(&n))
	if n != 1 {
		t.Errorf("filas en la serie = %d, quería 1", n)
	}
}

// Primera copia (polling): detenida y apagada, con dirección, sin unidad ni viaje.
// Duplicado (webhook, otro payload): sin estado, sin velocidad ni dirección.
func copiasDeUnaMuestra(t *testing.T, located time.Time) (primera, duplicado ingest.PosicionNormalizada) {
	t.Helper()
	lat, lon, kph := 10.5, -20.25, 0.0
	off, dir := "off", direccionSintetica
	var err error
	primera, err = ingest.Normalizar(ingest.Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "m1", Lat: &lat, Lon: &lon, LocatedAt: located,
		ReceivedAt: ahoraPrueba, Velocidad: &kph, EstadoVehiculo: &off, Direccion: &dir, Payload: []byte(`{"origen":"polling"}`),
	})
	requiere(t, err)
	duplicado, err = ingest.Normalizar(ingest.Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "m1", Lat: &lat, Lon: &lon, LocatedAt: located,
		ReceivedAt: ahoraPrueba.Add(time.Second), Payload: []byte(`{"origen":"webhook"}`),
	})
	requiere(t, err)
	if primera.DedupKey != duplicado.DedupKey {
		t.Fatal("las dos copias deben compartir llave")
	}
	return primera, duplicado
}

// Un duplicado con otro payload y sin estado no pisa lo que la primera copia ya
// guardó (estado, velocidad, dirección, payload), pero sí completa unidad y viaje.
// La serie conserva la primera copia.
func TestDuplicadoSinEstadoNoPisaPosicionActual(t *testing.T) {
	e := preparar(t)
	en, proy := enlaces(e), proyeccion(e)
	at := procesamiento.NuevoAtribuidor(e.store, en, proy)
	primera, dup := copiasDeUnaMuestra(t, h(4))
	_, err := at.Registrar(e.ctx, primera) // sin enlace: nace sin unidad
	requiere(t, err)
	abierto(t, e, en, "e1", "m1", "veh-X", h(2))
	estado(t, e, en, "u1", "veh-X", h(3))
	viaje(t, e, proy, "v1", "EN_TRANSITO", "2026-12-03T11:00:00Z", "u1")

	got, err := at.Registrar(e.ctx, dup)
	requiere(t, err)
	if !got.Duplicada {
		t.Fatalf("debía ser duplicada: %+v", got)
	}
	vivo, err := e.store.PosicionVigente(e.ctx, "u1")
	requiere(t, err)
	if vivo.ViajeID == nil || *vivo.ViajeID != "v1" || vivo.ClienteID == nil || *vivo.ClienteID != "c-v1" {
		t.Errorf("el duplicado no completó viaje y cliente: %+v", vivo)
	}
	if vivo.EstadoVehiculo == nil || *vivo.EstadoVehiculo != "off" {
		t.Errorf("estado_vehiculo = %v, quería off", vivo.EstadoVehiculo)
	}
	if vivo.Velocidad == nil || *vivo.Velocidad != 0 {
		t.Errorf("velocidad = %v, quería 0", vivo.Velocidad)
	}
	if vivo.Direccion == nil || *vivo.Direccion != direccionSintetica {
		t.Errorf("direccion = %v, quería la guardada", vivo.Direccion)
	}
	if !strings.Contains(string(vivo.Payload), "polling") {
		t.Errorf("payload = %s, quería el de la primera copia", vivo.Payload)
	}
	esperar(t, "unidad en la serie", "u1", unidadGuardada(t, e, primera.DedupKey))
	var estadoSerie, payload string
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*), max(estado_vehiculo), max(payload::text) FROM procesamiento.posicion WHERE vehicle_id = 'm1'`).Scan(&n, &estadoSerie, &payload))
	if n != 1 || estadoSerie != "off" || !strings.Contains(payload, "polling") {
		t.Errorf("la serie debe conservar la primera copia: n=%d estado=%q payload=%s", n, estadoSerie, payload)
	}
}
