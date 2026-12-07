package ingest

import (
	"fmt"
	"strings"
	"testing"
)

// Fixture sintético con la forma real de Motive: la dirección legible es
// current_location.current_location (un string).
func polling(direccion string) []byte {
	return []byte(fmt.Sprintf(`{"vehicles":[{"vehicle":{"id":900001,"number":"X-1","vin":"VIN0",
	  "current_location":{"lat":10.5,"lon":-20.25,"bearing":1,"kph":0,"located_at":"2026-11-30T10:00:00Z",
	  "vehicle_state":"off"%s}}}],"pagination":{"per_page":25,"page_no":1,"total":1}}`, direccion))
}

func TestParsePollingExtraeLaDireccion(t *testing.T) {
	casos := []struct {
		nombre, campo string
		quiere        string // "" = nil
	}{
		{"cadena", `,"current_location":"Calle Sintetica 123"`, "Calle Sintetica 123"},
		{"con espacios", `,"current_location":"  Calle Sintetica 123 "`, "Calle Sintetica 123"},
		{"ausente", ``, ""},
		{"null", `,"current_location":null`, ""},
		{"vacía", `,"current_location":""`, ""},
		{"solo espacios", `,"current_location":"   "`, ""},
		// Un tipo inesperado no descarta la posición del vehículo: solo la dirección.
		{"objeto", `,"current_location":{"a":1}`, ""},
		{"número", `,"current_location":7`, ""},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			pos, om, err := ParsePolling(polling(c.campo))
			if err != nil || len(pos) != 1 || om.Total() != 0 {
				t.Fatalf("la posición debía conservarse: %v %v %+v", err, pos, om)
			}
			got := pos[0].Direccion
			switch {
			case c.quiere == "" && got != nil:
				t.Errorf("quería nil, got %q", *got)
			case c.quiere != "" && (got == nil || *got != c.quiere):
				t.Errorf("quería %q, got %v", c.quiere, got)
			}
		})
	}
}

// Un error de ingesta no repite el contenido recibido. Cada caso pone el texto de
// una dirección sintética en el campo que hace fallar el parseo, que es donde un
// error construido con %v/%w del valor lo incluiría (p. ej. time.Parse cita el
// valor recibido). Si alguien envolviera ese error, la prueba falla.
func TestDireccionNoSeFiltraAErrores(t *testing.T) {
	const dir = "Calle Sintetica 9"
	casos := map[string]string{
		"located_at inválido":  `{"data":{"vehicle_id":900001,"lat":1,"lon":1,"located_at":"` + dir + `"}}`,
		"lat con tipo erróneo": `{"data":{"vehicle_id":900001,"lat":"` + dir + `","lon":1,"located_at":"2026-11-30T10:00:00Z"}}`,
		"JSON truncado":        `{"data":{"vehicle_id":900001,"located_at":"` + dir,
	}
	for nombre, payload := range casos {
		t.Run(nombre, func(t *testing.T) {
			_, err := ParseWebhookV2([]byte(payload))
			if err == nil {
				t.Fatal("el payload debía fallar")
			}
			if strings.Contains(err.Error(), "Sintetica") {
				t.Fatalf("el error trae el contenido recibido: %v", err)
			}
		})
	}
	// Normalizar tampoco cita el payload ni la dirección al rechazar una muestra.
	dirTxt := dir
	if _, err := Normalizar(Muestra{Fuente: "motive", Objeto: "unidad", VehicleID: "v", Direccion: &dirTxt}); err == nil || strings.Contains(err.Error(), "Sintetica") {
		t.Fatalf("Normalizar: %v", err)
	}
}
