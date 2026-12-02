package ingest

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
)

var recibidoPrueba = time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC)

func leerFixture(t *testing.T, nombre string) []byte {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + nombre)
	if err != nil {
		t.Fatalf("leer fixture %s: %v", nombre, err)
	}
	return raw
}

func TestParsePollingSintetico(t *testing.T) {
	posiciones, err := ParsePolling(leerFixture(t, "polling.json"), recibidoPrueba)
	if err != nil {
		t.Fatalf("ParsePolling: %v", err)
	}
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	p := posiciones[0]
	if p.Fuente != "motive" || p.Objeto != "unidad" || p.VehicleID != "veh-001" {
		t.Errorf("identidad inesperada: %+v", p)
	}
	if p.Lat != 19.4326 || p.Lon != -99.1332 {
		t.Errorf("coordenadas inesperadas: %v, %v", p.Lat, p.Lon)
	}
	if !p.LocatedAt.Equal(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("located_at inesperado: %v", p.LocatedAt)
	}
	if !p.ReceivedAt.Equal(recibidoPrueba) {
		t.Errorf("received_at inesperado: %v", p.ReceivedAt)
	}
	if p.Rumbo == nil || *p.Rumbo != 180 || p.Velocidad == nil || *p.Velocidad != 54.5 {
		t.Errorf("rumbo/velocidad inesperados: %v, %v", p.Rumbo, p.Velocidad)
	}
	if p.EstadoVehiculo == nil || *p.EstadoVehiculo != "on" {
		t.Errorf("estado_vehiculo inesperado: %v", p.EstadoVehiculo)
	}
	if p.DedupKey == "" {
		t.Error("falta dedup_key")
	}
	if !json.Valid(p.Payload) {
		t.Error("el payload conservado no es JSON válido")
	}
}

func TestParseWebhookV2Sintetico(t *testing.T) {
	posiciones, err := ParseWebhookV2(leerFixture(t, "webhook_v2.json"), recibidoPrueba)
	if err != nil {
		t.Fatalf("ParseWebhookV2: %v", err)
	}
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	p := posiciones[0]
	if p.VehicleID != "veh-001" || p.Lat != 19.4326 || p.Lon != -99.1332 {
		t.Errorf("posición inesperada: %+v", p)
	}
	if p.Velocidad == nil || *p.Velocidad != 54.5 {
		t.Errorf("velocidad inesperada: %v", p.Velocidad)
	}
	// El fixture sintético usa type (vehicle_moving), no vehicle_state.
	if p.EstadoVehiculo == nil || *p.EstadoVehiculo != "vehicle_moving" {
		t.Errorf("estado_vehiculo inesperado: %v", p.EstadoVehiculo)
	}
}

func TestNormalizarRechazaCoordenadasFueraDeRango(t *testing.T) {
	lat, lon := 91.0, 0.0
	_, err := Normalizar(Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		Lat: &lat, Lon: &lon, LocatedAt: recibidoPrueba, ReceivedAt: recibidoPrueba,
		Payload: json.RawMessage(`{}`),
	})
	if platformerrors.AsCategory(err) != platformerrors.CategoryValidacion {
		t.Fatalf("lat fuera de rango: se esperaba validación, se obtuvo %v", err)
	}

	lat, lon = 0, -181.0
	_, err = Normalizar(Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		Lat: &lat, Lon: &lon, LocatedAt: recibidoPrueba, ReceivedAt: recibidoPrueba,
		Payload: json.RawMessage(`{}`),
	})
	if platformerrors.AsCategory(err) != platformerrors.CategoryValidacion {
		t.Fatalf("lon fuera de rango: se esperaba validación, se obtuvo %v", err)
	}

	_, err = Normalizar(Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		LocatedAt: recibidoPrueba, ReceivedAt: recibidoPrueba,
		Payload: json.RawMessage(`{}`),
	})
	if platformerrors.AsCategory(err) != platformerrors.CategoryValidacion {
		t.Fatalf("coordenadas ausentes: se esperaba validación, se obtuvo %v", err)
	}
}

func TestNormalizarRechazaTimestamps(t *testing.T) {
	lat, lon := 19.0, -99.0
	_, err := Normalizar(Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		Lat: &lat, Lon: &lon, ReceivedAt: recibidoPrueba,
		Payload: json.RawMessage(`{}`),
	})
	if platformerrors.AsCategory(err) != platformerrors.CategoryValidacion {
		t.Fatalf("located_at cero: se esperaba validación, se obtuvo %v", err)
	}

	_, err = ParsePolling([]byte(`{"vehicles":[{"id":"v","current_location":{"lat":1,"lon":2,"located_at":"no-es-fecha"}}]}`), recibidoPrueba)
	if platformerrors.AsCategory(err) != platformerrors.CategoryValidacion {
		t.Fatalf("located_at inválido: se esperaba validación, se obtuvo %v", err)
	}
}

func TestDedupKeyDeterminista(t *testing.T) {
	base := Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		Lat: ptr(19.4326), Lon: ptr(-99.1332),
		LocatedAt:  time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		ReceivedAt: recibidoPrueba,
		Payload:    json.RawMessage(`{"b":2,"a":1}`),
	}
	p1, err := Normalizar(base)
	if err != nil {
		t.Fatalf("Normalizar: %v", err)
	}

	// El mismo contenido con otro orden de claves produce la misma llave.
	otra := base
	otra.Payload = json.RawMessage(`{"a":1,"b":2}`)
	p2, err := Normalizar(otra)
	if err != nil {
		t.Fatalf("Normalizar: %v", err)
	}
	if p1.DedupKey != p2.DedupKey {
		t.Errorf("la llave debe ser canónica: %s != %s", p1.DedupKey, p2.DedupKey)
	}

	// Cambiar vehículo, located_at o contenido cambia la llave.
	casos := map[string]func(*Muestra){
		"vehículo": func(m *Muestra) { m.VehicleID = "veh-002" },
		"located_at": func(m *Muestra) {
			m.LocatedAt = m.LocatedAt.Add(time.Second)
		},
		"contenido": func(m *Muestra) { m.Payload = json.RawMessage(`{"a":1,"b":3}`) },
	}
	for nombre, mutar := range casos {
		m := base
		mutar(&m)
		p, err := Normalizar(m)
		if err != nil {
			t.Fatalf("%s: %v", nombre, err)
		}
		if p.DedupKey == p1.DedupKey {
			t.Errorf("%s: la llave no cambió", nombre)
		}
	}
}

func TestDedupKeyNoDependeDelOffsetDeZona(t *testing.T) {
	lat, lon := 19.0, -99.0
	m := Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		Lat: &lat, Lon: &lon, ReceivedAt: recibidoPrueba,
		Payload: json.RawMessage(`{}`),
	}
	m.LocatedAt = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	utc, err := Normalizar(m)
	if err != nil {
		t.Fatalf("Normalizar UTC: %v", err)
	}
	m.LocatedAt = time.Date(2026, 12, 1, 4, 0, 0, 0, time.FixedZone("CST", -6*3600))
	otraZona, err := Normalizar(m)
	if err != nil {
		t.Fatalf("Normalizar con offset: %v", err)
	}
	if utc.DedupKey != otraZona.DedupKey {
		t.Error("el mismo instante con otro offset debe producir la misma llave")
	}
}

func ptr[T any](v T) *T { return &v }
