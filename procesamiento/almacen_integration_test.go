package procesamiento_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/migrate"
	platformpgxpool "github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
	"github.com/AI27-Tech/pf-svc-procesamiento/internal/dbtest"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ahoraPrueba = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

type entorno struct {
	ctx   context.Context
	admin *pgx.Conn
	pool  *pgxpool.Pool
	store *procesamiento.Almacen
}

// preparar aplica las migraciones reales sobre una base efímera y abre el
// almacén con el pool del rol op_procesamiento y un reloj fijo.
func preparar(t *testing.T) *entorno {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	dbtest.Serializar(t, ctx)
	admin, closeAdmin := dbtest.AdminConn(t, ctx)

	limpiar := func() {
		dbtest.Exec(t, ctx, admin, `DROP SCHEMA IF EXISTS procesamiento CASCADE`)
		dbtest.Exec(t, ctx, admin, `DROP ROLE IF EXISTS op_procesamiento`)
	}
	limpiar()

	resolver := func(string) (migrate.Ejecutor, error) { return admin, nil }
	if err := migrate.Aplicar(ctx, migrations.Modulo(), resolver); err != nil {
		closeAdmin()
		cancel()
		t.Fatalf("aplicar migraciones: %v", err)
	}

	rawPool, closePool := dbtest.PoolAs(t, ctx, migrations.Rol)
	pool := &platformpgxpool.Pool{Pool: rawPool, Role: migrations.Rol}
	store := procesamiento.NuevoAlmacen(pool, procesamiento.RelojFunc(func() time.Time { return ahoraPrueba }))

	t.Cleanup(func() {
		closePool()
		limpiar()
		closeAdmin()
		cancel()
	})
	return &entorno{ctx: ctx, admin: admin, pool: rawPool, store: store}
}

func TestMigracionesIdempotentesYPrivilegios(t *testing.T) {
	e := preparar(t)

	// Reaplicar no debe fallar ni duplicar efecto.
	resolver := func(string) (migrate.Ejecutor, error) { return e.admin, nil }
	if err := migrate.Aplicar(e.ctx, migrations.Modulo(), resolver); err != nil {
		t.Fatalf("reaplicar migraciones: %v", err)
	}

	var existe bool
	if err := e.admin.QueryRow(e.ctx, `
		SELECT EXISTS (SELECT 1 FROM information_schema.tables
		 WHERE table_schema = 'procesamiento' AND table_name = 'unidad_viaje')`).Scan(&existe); err != nil {
		t.Fatalf("consultar unidad_viaje: %v", err)
	}
	if !existe {
		t.Error("unidad_viaje debe existir tras la migración 0003")
	}
	// La proyección se escribe, pero no se borra ni se purga.
	mustDeny(t, e.ctx, e.pool, `DELETE FROM procesamiento.unidad_viaje`,
		"permission denied for table unidad_viaje", "no se borra la proyección de viajes")
	mustDeny(t, e.ctx, e.pool, `UPDATE procesamiento.inbox_evento SET tipo = 'x'`,
		"permission denied for table inbox_evento", "el inbox solo se registra")

	// El rol puede su flujo: correspondencia, serie cruda y estado vivo.
	mustExec(t, e.ctx, e.pool, `
		INSERT INTO procesamiento.dispositivo_gps
		  (fuente, vehicle_id, gps_id, vehiculo_id, unidad_id, vin, number, estado_recepcion)
		VALUES ('motive', 'veh-1', 'gps-1', 'vehiculo-1', 'unidad-1', 'VIN-X', 'T-1', 'recibiendo')`)
	mustExec(t, e.ctx, e.pool, `
		UPDATE procesamiento.dispositivo_gps SET estado_recepcion = 'sin_senal'
		 WHERE fuente = 'motive' AND vehicle_id = 'veh-1'`)
	mustExec(t, e.ctx, e.pool, `
		INSERT INTO procesamiento.posicion
		  (dedup_key, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, payload)
		VALUES ('k1', 'motive', 'unidad', 'veh-1', 19, -99, now(), now(), '{}')`)
	mustExec(t, e.ctx, e.pool, `
		INSERT INTO procesamiento.posicion_actual
		  (unidad_id, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, payload, dedup_key)
		VALUES ('unidad-1', 'motive', 'unidad', 'veh-1', 19, -99, now(), now(), '{}', 'k1')`)
	mustExec(t, e.ctx, e.pool, `
		UPDATE procesamiento.posicion_actual SET lat = 20 WHERE unidad_id = 'unidad-1'`)
	mustExec(t, e.ctx, e.pool, `DELETE FROM procesamiento.posicion WHERE dedup_key = 'k1'`)

	// DELETE solo existe en posicion.
	mustDeny(t, e.ctx, e.pool, `DELETE FROM procesamiento.dispositivo_gps`,
		"permission denied for table dispositivo_gps", "no se borra correspondencia")
	mustDeny(t, e.ctx, e.pool, `DELETE FROM procesamiento.posicion_actual`,
		"permission denied for table posicion_actual", "no se borra el estado vivo")
	// La serie cruda no se reescribe.
	mustDeny(t, e.ctx, e.pool, `UPDATE procesamiento.posicion SET lat = 0`,
		"permission denied for table posicion", "no se reescribe una muestra")

	// Sin privilegios por defecto para tablas futuras.
	dbtest.Exec(t, e.ctx, e.admin, `CREATE TABLE procesamiento.tabla_futura (id int)`)
	mustDeny(t, e.ctx, e.pool, `SELECT 1 FROM procesamiento.tabla_futura`,
		"permission denied for table tabla_futura", "una tabla futura no hereda privilegios")

	// Sin grants a otros esquemas (I1/I2).
	dbtest.Exec(t, e.ctx, e.admin, `CREATE SCHEMA ajeno_proc`)
	dbtest.Exec(t, e.ctx, e.admin, `CREATE TABLE ajeno_proc.dato (id int)`)
	t.Cleanup(func() { dbtest.Exec(t, e.ctx, e.admin, `DROP SCHEMA IF EXISTS ajeno_proc CASCADE`) })
	mustDeny(t, e.ctx, e.pool, `SELECT 1 FROM ajeno_proc.dato`,
		"permission denied for schema ajeno_proc", "op_procesamiento no alcanza otro esquema")
}

func TestDispositivoGPS(t *testing.T) {
	e := preparar(t)
	unidad := "unidad-1"
	d := procesamiento.DispositivoGPS{
		Fuente: "motive", VehicleID: "veh-1", VIN: "VIN-SINTETICO", Number: "T-1",
		GPSID: strptr("gps-1"), VehiculoID: strptr("vehiculo-1"), UnidadID: &unidad,
		EstadoRecepcion: "recibiendo",
	}
	if err := e.store.GuardarDispositivo(e.ctx, d); err != nil {
		t.Fatalf("GuardarDispositivo: %v", err)
	}
	got, err := e.store.Dispositivo(e.ctx, "motive", "veh-1")
	if err != nil {
		t.Fatalf("Dispositivo: %v", err)
	}
	if got.VIN != d.VIN || got.Number != d.Number || got.GPSID == nil || *got.GPSID != "gps-1" {
		t.Errorf("dispositivo inesperado: %+v", got)
	}

	// Misma llave: actualiza, no duplica.
	d.EstadoRecepcion = "sin_senal"
	d.UnidadID = nil
	if err := e.store.GuardarDispositivo(e.ctx, d); err != nil {
		t.Fatalf("GuardarDispositivo actualización: %v", err)
	}
	var n int
	if err := e.admin.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.dispositivo_gps`).Scan(&n); err != nil {
		t.Fatalf("contar dispositivos: %v", err)
	}
	if n != 1 {
		t.Fatalf("se esperaba 1 dispositivo, hay %d", n)
	}
	got, err = e.store.Dispositivo(e.ctx, "motive", "veh-1")
	if err != nil {
		t.Fatalf("Dispositivo tras actualizar: %v", err)
	}
	if got.EstadoRecepcion != "sin_senal" || got.UnidadID != nil {
		t.Errorf("actualización inesperada: %+v", got)
	}
}

func TestDedupOrdenYReconstruccion(t *testing.T) {
	e := preparar(t)
	unidad := "unidad-1"
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	p1 := posicionDePrueba(t, "veh-1", unidad, base, base.Add(time.Second), 19.1)
	insertada, err := e.store.RegistrarPosicion(e.ctx, p1)
	if err != nil || !insertada {
		t.Fatalf("primera posición: insertada=%v err=%v", insertada, err)
	}

	// Duplicado: no inserta y no toca el estado vivo.
	insertada, err = e.store.RegistrarPosicion(e.ctx, p1)
	if err != nil {
		t.Fatalf("duplicado: %v", err)
	}
	if insertada {
		t.Error("el duplicado no debe insertarse")
	}
	if n := contarPosiciones(t, e, unidad); n != 1 {
		t.Fatalf("el duplicado creó filas: %d", n)
	}

	// Atrasada: se conserva en la serie, pero no hace retroceder el estado vivo.
	vieja := posicionDePrueba(t, "veh-1", unidad, base.Add(-time.Hour), base.Add(2*time.Second), 18.0)
	insertada, err = e.store.RegistrarPosicion(e.ctx, vieja)
	if err != nil || !insertada {
		t.Fatalf("posición atrasada: insertada=%v err=%v", insertada, err)
	}
	vigente, err := e.store.PosicionVigente(e.ctx, unidad)
	if err != nil {
		t.Fatalf("PosicionVigente: %v", err)
	}
	if !vigente.LocatedAt.Equal(base) || vigente.Lat != 19.1 {
		t.Errorf("la atrasada movió el estado vivo: %+v", vigente)
	}
	if n := contarPosiciones(t, e, unidad); n != 2 {
		t.Fatalf("la atrasada debe conservarse: hay %d", n)
	}

	// Más reciente: avanza el estado vivo.
	nueva := posicionDePrueba(t, "veh-1", unidad, base.Add(time.Minute), base.Add(3*time.Second), 19.2)
	insertada, err = e.store.RegistrarPosicion(e.ctx, nueva)
	if err != nil || !insertada {
		t.Fatalf("posición nueva: insertada=%v err=%v", insertada, err)
	}
	vigente, err = e.store.PosicionVigente(e.ctx, unidad)
	if err != nil {
		t.Fatalf("PosicionVigente: %v", err)
	}
	if !vigente.LocatedAt.Equal(base.Add(time.Minute)) || vigente.Lat != 19.2 {
		t.Errorf("la más reciente no avanzó: %+v", vigente)
	}

	// Reconstruible desde posicion: se vacía la proyección y se rehace.
	dbtest.Exec(t, e.ctx, e.admin, `TRUNCATE procesamiento.posicion_actual`)
	if err := e.store.ReconstruirPosicionActual(e.ctx); err != nil {
		t.Fatalf("ReconstruirPosicionActual: %v", err)
	}
	vigente, err = e.store.PosicionVigente(e.ctx, unidad)
	if err != nil {
		t.Fatalf("PosicionVigente tras reconstruir: %v", err)
	}
	if !vigente.LocatedAt.Equal(base.Add(time.Minute)) || vigente.Lat != 19.2 {
		t.Errorf("reconstrucción inesperada: %+v", vigente)
	}
}

func TestPurgaConRelojFijo(t *testing.T) {
	e := preparar(t)
	unidadVieja := "unidad-vieja"
	unidadReciente := "unidad-reciente"

	vieja := posicionDePrueba(t, "veh-viejo", unidadVieja,
		ahoraPrueba.Add(-91*24*time.Hour), ahoraPrueba.Add(-91*24*time.Hour), 19.0)
	reciente := posicionDePrueba(t, "veh-reciente", unidadReciente,
		ahoraPrueba.Add(-89*24*time.Hour), ahoraPrueba.Add(-89*24*time.Hour), 19.1)
	for _, p := range []procesamiento.Posicion{vieja, reciente} {
		if _, err := e.store.RegistrarPosicion(e.ctx, p); err != nil {
			t.Fatalf("RegistrarPosicion: %v", err)
		}
	}

	borradas, err := e.store.PurgarPosiciones(e.ctx)
	if err != nil {
		t.Fatalf("PurgarPosiciones: %v", err)
	}
	if borradas != 1 {
		t.Fatalf("se esperaba purgar 1 fila, se purgaron %d", borradas)
	}
	if n := contarPosiciones(t, e, unidadVieja); n != 0 {
		t.Errorf("la posición de 91 días debió purgarse, quedan %d", n)
	}
	if n := contarPosiciones(t, e, unidadReciente); n != 1 {
		t.Errorf("la posición de 89 días debió conservarse, hay %d", n)
	}
	// El estado vivo no se borra con la purga (DELETE solo en posicion).
	if _, err := e.store.PosicionVigente(e.ctx, unidadVieja); err != nil {
		t.Errorf("el estado vivo no debe purgarse: %v", err)
	}
}

func posicionDePrueba(t *testing.T, vehicleID, unidadID string, locatedAt, receivedAt time.Time, lat float64) procesamiento.Posicion {
	t.Helper()
	lon := -99.1332
	payload := json.RawMessage(fmt.Sprintf(
		`{"vehicle_id":%q,"lat":%v,"lon":%v,"located_at":%q}`,
		vehicleID, lat, lon, locatedAt.Format(time.RFC3339Nano)))
	n, err := ingest.Normalizar(ingest.Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: vehicleID,
		Lat: &lat, Lon: &lon, LocatedAt: locatedAt, ReceivedAt: receivedAt,
		Payload: payload,
	})
	if err != nil {
		t.Fatalf("normalizar posición de prueba: %v", err)
	}
	unidad := unidadID
	return procesamiento.Posicion{PosicionNormalizada: n, UnidadID: &unidad}
}

func contarPosiciones(t *testing.T, e *entorno, unidadID string) int {
	t.Helper()
	var n int
	if err := e.admin.QueryRow(e.ctx,
		`SELECT count(*) FROM procesamiento.posicion WHERE unidad_id = $1`, unidadID).Scan(&n); err != nil {
		t.Fatalf("contar posiciones: %v", err)
	}
	return n
}

func mustExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql); err != nil {
		t.Fatalf("la operación debía permitirse: %v", err)
	}
}

func mustDeny(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql, wantErr, msg string) {
	t.Helper()
	_, err := pool.Exec(ctx, sql)
	if err == nil {
		t.Fatalf("%s: la operación tuvo éxito pero debía ser denegada", msg)
	}
	if !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("%s: se esperaba un error con %q, se obtuvo: %v", msg, wantErr, err)
	}
}

func strptr(s string) *string { return &s }
