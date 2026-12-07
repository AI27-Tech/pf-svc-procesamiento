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

// Un
// error de parseo no repite el contenido recibido.
func TestDireccionNoSeFiltraAErrores(t *testing.T) {
	_, _, err := ParsePolling([]byte(`{"vehicles":[` + strings.Repeat("x", 3) + `Calle Sintetica 9`))
	if err == nil || strings.Contains(err.Error(), "Sintetica") {
		t.Fatalf("el error no debe traer el contenido: %v", err)
	}
}
