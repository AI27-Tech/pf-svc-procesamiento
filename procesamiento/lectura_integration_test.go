package procesamiento_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"context"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

type autenticadorInterno struct{}

func (autenticadorInterno) VerifyToken(context.Context, string) (*auth.Claims, error) {
	return &auth.Claims{Subject: "s", Rol: "administrador", Audiencia: auth.AudienciaInterno}, nil
}

// Lectura de punta a punta contra la proyección y el almacén reales: solo sale
// la unidad cuyo viaje en curso es este, y sin vehicle_id ni payload.
func TestLecturaDePuntaAPunta(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const (
		viajeID = "11111111-1111-4111-8111-111111111111"
		uMia    = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
		uSin    = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2"
	)
	viaje(t, e, proy, viajeID, "EN_TRANSITO", "2026-12-03T11:00:00Z", uMia, uSin)

	requiere(t, e.store.GuardarDispositivo(e.ctx, procesamiento.DispositivoGPS{
		Fuente: "motive", VehicleID: "100001", UnidadID: strptr(uMia), VIN: "VIN-1", Number: "N-1", EstadoRecepcion: "activo",
	}))
	at := procesamiento.NuevoAtribuidor(e.store, proy)
	_, err := at.Registrar(e.ctx, normalizada(t, "100001", ahoraPrueba.Add(-time.Minute)))
	requiere(t, err)

	mux := http.NewServeMux()
	procesamiento.NuevaLectura(proy, e.store, nil).Routes(mux, autenticadorInterno{})
	pedir := func(id string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/viajes/"+id+"/posiciones", nil)
		r.Header.Set("Authorization", "Bearer x")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}

	w := pedir(viajeID)
	if w.Code != 200 {
		t.Fatalf("status = %d: %s", w.Code, w.Body)
	}
	var res struct {
		Posiciones []struct {
			UnidadID string  `json:"unidad_id"`
			Lat      float64 `json:"lat"`
		} `json:"posiciones"`
	}
	requiere(t, json.Unmarshal(w.Body.Bytes(), &res))
	if len(res.Posiciones) != 1 || res.Posiciones[0].UnidadID != uMia || res.Posiciones[0].Lat != 10.5 {
		t.Fatalf("posiciones inesperadas: %s", w.Body)
	}
	for _, prohibido := range []string{"vehicle_id", "gps_id", "payload", "100001"} {
		if strings.Contains(w.Body.String(), prohibido) {
			t.Fatalf("la respuesta expone %q: %s", prohibido, w.Body)
		}
	}

	if w := pedir("33333333-3333-4333-8333-333333333333"); w.Code != 404 {
		t.Fatalf("viaje inexistente: status = %d", w.Code)
	}

	// Un viaje cerrado responde 200 con lista vacía.
	requiere(t, enviar(t, e, proy, "viaje.estado_cambiado",
		`{"viaje_id":"`+viajeID+`","a_estado":"CERRADO","cambiado_en":"2026-12-03T22:00:00Z"}`))
	if w := pedir(viajeID); w.Code != 200 || !strings.Contains(w.Body.String(), `"posiciones":[]`) {
		t.Fatalf("viaje no en curso: %d %s", w.Code, w.Body)
	}
}
