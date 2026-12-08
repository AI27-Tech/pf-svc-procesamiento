package ingest

import (
	"encoding/json"
	"fmt"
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

// parsePollingEnVentana verifica que received_at salga del reloj del sistema
// durante el parseo, no del payload ni de un valor inyectado por el llamador.
func parsePollingEnVentana(t *testing.T, payload []byte) []PosicionNormalizada {
	t.Helper()
	antes := time.Now().UTC()
	posiciones, _, err := ParsePolling(payload)
	despues := time.Now().UTC()
	if err != nil {
		t.Fatalf("ParsePolling: %v", err)
	}
	verificarReceivedAt(t, posiciones, antes, despues)
	return posiciones
}

func verificarReceivedAt(t *testing.T, posiciones []PosicionNormalizada, antes, despues time.Time) {
	t.Helper()
	for _, p := range posiciones {
		if p.ReceivedAt.Before(antes) || p.ReceivedAt.After(despues) {
			t.Errorf("received_at fuera del parseo: %v (ventana %v a %v)", p.ReceivedAt, antes, despues)
		}
	}
}

func TestParsePollingSintetico(t *testing.T) {
	// Forma sin envoltura (la API no la emite): id como cadena; tolerada.
	posiciones := parsePollingEnVentana(t, leerFixture(t, "polling_sin_envoltura.json"))
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	p := posiciones[0]
	if p.Fuente != "motive" || p.Objeto != "unidad" || p.VehicleID != "veh-001" {
		t.Errorf("identidad inesperada: %+v", p)
	}
	if p.Number != "NUM-SINTETICO-001" || p.VIN != "VIN-SINTETICO-0001" {
		t.Errorf("dispositivo inesperado: number=%q vin=%q", p.Number, p.VIN)
	}
	if p.Lat != 10.5 || p.Lon != -20.25 {
		t.Errorf("coordenadas inesperadas: %v, %v", p.Lat, p.Lon)
	}
	if !p.LocatedAt.Equal(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("located_at inesperado: %v", p.LocatedAt)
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

func TestParsePollingFormaReal(t *testing.T) {
	// Forma real: vehicles + pagination, elementos envueltos en vehicle, id numérico.
	posiciones := parsePollingEnVentana(t, leerFixture(t, "polling_real.json"))
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	p := posiciones[0]
	if p.VehicleID != "900001" {
		t.Errorf("vehicle_id inesperado: %q", p.VehicleID)
	}
	if p.Number != "NUM-SINTETICO-001" || p.VIN != "VIN-SINTETICO-0001" {
		t.Errorf("dispositivo inesperado: number=%q vin=%q", p.Number, p.VIN)
	}
	if p.Lat != 10.5 || p.Lon != -20.25 {
		t.Errorf("coordenadas inesperadas: %v, %v", p.Lat, p.Lon)
	}
	if !p.LocatedAt.Equal(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("located_at inesperado: %v", p.LocatedAt)
	}
	if p.Rumbo == nil || *p.Rumbo != 180 || p.Velocidad == nil || *p.Velocidad != 54.5 {
		t.Errorf("rumbo/velocidad inesperados: %v, %v", p.Rumbo, p.Velocidad)
	}
	if p.EstadoVehiculo == nil || *p.EstadoVehiculo != "on" {
		t.Errorf("estado_vehiculo inesperado: %v", p.EstadoVehiculo)
	}
}

// Regresión: la API real envuelve cada elemento en "vehicle". El parser anterior
// omitía todos como Otras y no guardaba ninguna posición.
func TestParsePollingEnvolturaVehicleRegresion(t *testing.T) {
	antes := time.Now().UTC()
	posiciones, om, err := ParsePolling(leerFixture(t, "polling_dos_vehiculos_envueltos.json"))
	despues := time.Now().UTC()
	if err != nil {
		t.Fatal(err)
	}
	if len(posiciones) != 2 || om.Total() != 0 {
		t.Fatalf("se esperaban 2 posiciones y 0 omitidas, hay %d y %+v", len(posiciones), om)
	}
	verificarReceivedAt(t, posiciones, antes, despues)
	if posiciones[0].VehicleID != "900001" || posiciones[1].VehicleID != "900002" {
		t.Errorf("vehicle_id inesperados: %q, %q", posiciones[0].VehicleID, posiciones[1].VehicleID)
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(posiciones[0].Payload, &payload); err != nil || payload["vehicle"] != nil {
		t.Errorf("el payload debe ser el vehículo sin envoltura: %v", err)
	}
}

func TestParsePollingCerosReales(t *testing.T) {
	// bearing y kph en 0 son valores reportados, no ausencia de dato.
	posiciones := parsePollingEnVentana(t, leerFixture(t, "polling_ceros.json"))
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	p := posiciones[0]
	if p.Rumbo == nil || *p.Rumbo != 0 {
		t.Errorf("rumbo 0 debe conservarse como valor real: %v", p.Rumbo)
	}
	if p.Velocidad == nil || *p.Velocidad != 0 {
		t.Errorf("velocidad 0 debe conservarse como valor real: %v", p.Velocidad)
	}
	if p.EstadoVehiculo == nil || *p.EstadoVehiculo != "off" {
		t.Errorf("estado_vehiculo inesperado: %v", p.EstadoVehiculo)
	}
}

func TestParsePollingOpcionalesAusentes(t *testing.T) {
	posiciones := parsePollingEnVentana(t, leerFixture(t, "polling_opcionales_ausentes.json"))
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	p := posiciones[0]
	if p.Number != "" || p.VIN != "" {
		t.Errorf("number/vin ausentes deben quedar vacíos: %q, %q", p.Number, p.VIN)
	}
	if p.Rumbo != nil || p.Velocidad != nil || p.EstadoVehiculo != nil {
		t.Errorf("opcionales ausentes deben quedar nil: %v, %v, %v", p.Rumbo, p.Velocidad, p.EstadoVehiculo)
	}
	if p.Lat != 10.5 || p.Lon != -20.25 {
		t.Errorf("coordenadas inesperadas: %v, %v", p.Lat, p.Lon)
	}
}

func TestParsePollingPaginaVacia(t *testing.T) {
	posiciones := parsePollingEnVentana(t, leerFixture(t, "polling_pagina_vacia.json"))
	if len(posiciones) != 0 {
		t.Fatalf("una página sin vehículos devuelve 0 posiciones, hay %d", len(posiciones))
	}
}

func TestParsePollingIDNumericoSinDecimales(t *testing.T) {
	casos := []struct {
		nombre string
		id     string
		esper  string
	}{
		{nombre: "entero", id: "123", esper: "123"},
		{nombre: "decimal", id: "123.0", esper: "123"},
		{nombre: "exponente", id: "1.23e2", esper: "123"},
	}
	for _, caso := range casos {
		t.Run(caso.nombre, func(t *testing.T) {
			payload := []byte(fmt.Sprintf(`{"vehicles":[{"vehicle":{"id":%s,"current_location":{"lat":10.5,"lon":-20.25,"located_at":"2026-12-01T10:00:00Z"}}}]}`, caso.id))
			posiciones := parsePollingEnVentana(t, payload)
			if len(posiciones) != 1 {
				t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
			}
			if posiciones[0].VehicleID != caso.esper {
				t.Errorf("vehicle_id = %q, se esperaba %q", posiciones[0].VehicleID, caso.esper)
			}
		})
	}
}

func TestParsePollingFormaPreviaVehicleID(t *testing.T) {
	// Sin envoltura, sin pagination y con vehicle_id en lugar de id: tolerada.
	payload := []byte(`{"vehicles":[{"vehicle_id":"veh-previo","current_location":{"lat":10.5,"lon":-20.25,"located_at":"2026-12-01T10:00:00Z"}}]}`)
	posiciones := parsePollingEnVentana(t, payload)
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	if posiciones[0].VehicleID != "veh-previo" {
		t.Errorf("vehicle_id inesperado: %q", posiciones[0].VehicleID)
	}
}

func TestParseWebhookV2Sintetico(t *testing.T) {
	antes := time.Now().UTC()
	posiciones, err := ParseWebhookV2(leerFixture(t, "webhook_v2.json"))
	despues := time.Now().UTC()
	if err != nil {
		t.Fatalf("ParseWebhookV2: %v", err)
	}
	verificarReceivedAt(t, posiciones, antes, despues)
	if len(posiciones) != 1 {
		t.Fatalf("se esperaba 1 posición, hay %d", len(posiciones))
	}
	p := posiciones[0]
	if p.VehicleID != "veh-001" || p.Lat != 10.5 || p.Lon != -20.25 {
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
	lat, lon := 10.5, -20.25
	_, err := Normalizar(Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		Lat: &lat, Lon: &lon, ReceivedAt: recibidoPrueba,
		Payload: json.RawMessage(`{}`),
	})
	if platformerrors.AsCategory(err) != platformerrors.CategoryValidacion {
		t.Fatalf("located_at cero: se esperaba validación, se obtuvo %v", err)
	}

	// En polling un located_at inválido omite al vehículo en lugar de fallar la página.
	pos, om, err := ParsePolling([]byte(`{"vehicles":[{"vehicle":{"id":"v","current_location":{"lat":1,"lon":2,"located_at":"no-es-fecha"}}}]}`))
	if err != nil || len(pos) != 0 || om.FechaInvalida != 1 {
		t.Fatalf("located_at inválido: pos=%d omitidas=%+v err=%v", len(pos), om, err)
	}
}

// La llave es fuente + vehicle_id + located_at (DEC-170): el payload no entra.
func TestDedupKeyDeterminista(t *testing.T) {
	base := Muestra{
		Fuente: "motive", Objeto: "unidad", VehicleID: "veh-001",
		Lat: ptr(10.5), Lon: ptr(-20.25),
		LocatedAt:  time.Date(2026, 12, 1, 10, 0, 0, 123456000, time.UTC),
		ReceivedAt: recibidoPrueba,
		Payload:    json.RawMessage(`{"current_location":{"lat":1},"kph":3,"city":"Sintetica"}`),
	}
	llave := func(nombre string, m Muestra) string {
		t.Helper()
		p, err := Normalizar(m)
		if err != nil {
			t.Fatalf("%s: %v", nombre, err)
		}
		return p.DedupKey
	}
	k := llave("base", base)

	// Polling y webhook: la misma muestra con payloads de campos distintos.
	webhook := base
	webhook.Payload = json.RawMessage(`{"id":"evt-1","speed":3,"odometer":10,"description":"Sintetica"}`)
	if llave("webhook", webhook) != k {
		t.Error("el payload no debe cambiar la llave")
	}

	casos := map[string]func(*Muestra){
		"fuente":   func(m *Muestra) { m.Fuente = "otra" },
		"vehículo": func(m *Muestra) { m.VehicleID = "veh-002" },
		"located_at": func(m *Muestra) {
			m.LocatedAt = m.LocatedAt.Add(time.Second)
		},
		// Mismo segundo, otra fracción: son muestras distintas.
		"fracción": func(m *Muestra) { m.LocatedAt = m.LocatedAt.Add(time.Millisecond) },
	}
	for nombre, mutar := range casos {
		m := base
		mutar(&m)
		if llave(nombre, m) == k {
			t.Errorf("%s: la llave no cambió", nombre)
		}
	}
}

func TestDedupKeyNoDependeDelOffsetDeZona(t *testing.T) {
	lat, lon := 10.5, -20.25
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
