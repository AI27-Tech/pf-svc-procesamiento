package procesamiento_test

import (
	"database/sql"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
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
	at := procesamiento.NuevoAtribuidor(e.store, proy)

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
