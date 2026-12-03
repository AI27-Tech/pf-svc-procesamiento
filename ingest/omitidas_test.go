package ingest

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

// Página sintética: un vehículo válido, uno sin current_location y uno con lat
// fuera de rango. Los valores marcados no deben aparecer en ningún mensaje.
const (
	idSinUbicacion = "SINT-ID-SIN-UBICACION"
	idLatInvalida  = "SINT-ID-LAT-INVALIDA"
	latInvalida    = "123.456789"
	lonInvalida    = "-45.678901"
)

const paginaMixta = `{"vehicles": [
	{"vehicle": {"id": "SINT-ID-VALIDO", "number": "N-1", "vin": "SINT-VIN-1",
	 "current_location": {"lat": 10.5, "lon": -20.25, "located_at": "2026-12-01T10:00:00Z"}}},
	{"vehicle": {"id": "` + idSinUbicacion + `", "number": "N-2", "vin": "SINT-VIN-2", "current_location": null}},
	{"vehicle": {"id": "` + idLatInvalida + `", "number": "N-3", "vin": "SINT-VIN-3",
	 "current_location": {"lat": ` + latInvalida + `, "lon": ` + lonInvalida + `, "located_at": "2026-12-01T10:00:00Z"}}}
], "pagination": {"per_page": 100, "page_no": 1, "total": 3}}`

func TestParsePollingOmiteVehiculosInvalidos(t *testing.T) {
	pos, om, err := ParsePolling([]byte(paginaMixta))
	if err != nil {
		t.Fatal(err)
	}
	if len(pos) != 1 || pos[0].VehicleID != "SINT-ID-VALIDO" {
		t.Fatalf("debía registrar solo el válido: %+v", pos)
	}
	if want := (Omitidas{SinUbicacion: 1, CoordenadasInvalidas: 1}); om != want || om.Total() != 2 {
		t.Fatalf("omitidas %+v, quería %+v", om, want)
	}
}

func TestParsePollingFechaYFormaInvalidas(t *testing.T) {
	_, om, err := ParsePolling([]byte(`{"vehicles": [
		{"id": "a", "current_location": {"lat": 1, "lon": 2, "located_at": "ayer"}},
		{"current_location": {"lat": 1, "lon": 2, "located_at": "2026-12-01T10:00:00Z"}},
		{"id": "b", "current_location": {"lat": 1, "located_at": "2026-12-01T10:00:00Z"}}]}`))
	if err != nil || om != (Omitidas{FechaInvalida: 1, CoordenadasInvalidas: 1, Otras: 1}) {
		t.Fatalf("omitidas %+v err=%v", om, err)
	}
}

func TestParsePollingJSONMalformadoSigueFallando(t *testing.T) {
	for _, payload := range []string{`{"vehicles": [`, `{"otro": 1}`, `{"vehicles": 5}`} {
		if _, _, err := ParsePolling([]byte(payload)); err == nil {
			t.Errorf("la página %q debía fallar", payload)
		}
	}
}

// Los errores y logs no deben llevar ids, VIN ni valores de coordenadas.
func TestMensajesNoFiltranIDNiCoordenadas(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))

	_, om, err := ParsePolling([]byte(paginaMixta))
	log.Info("parseo", slog.Any("error", err), slog.Int("omitidas", om.Total()))

	lat, lon := 123.456789, -45.678901
	_, errNorm := Normalizar(Muestra{Fuente: "motive", Objeto: "unidad", VehicleID: idLatInvalida, Lat: &lat, Lon: &lon})
	log.Warn("normalizar", slog.Any("error", errNorm))
	lat = 10
	_, errLon := Normalizar(Muestra{Fuente: "motive", Objeto: "unidad", VehicleID: idLatInvalida, Lat: &lat, Lon: &lon})
	log.Warn("normalizar", slog.Any("error", errLon))
	_, errWebhook := ParseWebhookV2([]byte(`{"data": {"vehicle_id": "` + idLatInvalida + `", "lat": ` + latInvalida + `, "lon": 1, "located_at": "2026-12-01T10:00:00Z"}}`))
	log.Warn("webhook", slog.Any("error", errWebhook))
	if errNorm == nil || errLon == nil || errWebhook == nil {
		t.Fatal("las coordenadas inválidas debían rechazarse")
	}

	salida := buf.String()
	for _, prohibido := range []string{idSinUbicacion, idLatInvalida, "SINT-VIN", latInvalida, lonInvalida, "123.45", "45.67"} {
		if strings.Contains(salida, prohibido) {
			t.Errorf("el log contiene %q: %s", prohibido, salida)
		}
	}
}
