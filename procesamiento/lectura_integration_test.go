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
	"github.com/google/uuid"
)

// autenticadorInterno entrega claims según el token: "interno" (por defecto),
// "reaccion", y "cliente:<tenant>".
type autenticadorInterno struct{}

func (autenticadorInterno) VerifyToken(_ context.Context, t string) (*auth.Claims, error) {
	switch {
	case t == "reaccion":
		return &auth.Claims{Subject: "s", Rol: "reaccion", Audiencia: auth.AudienciaInterno}, nil
	case strings.HasPrefix(t, "cliente:"):
		return &auth.Claims{Subject: "c", Rol: "cliente", TenantID: strings.TrimPrefix(t, "cliente:"), Audiencia: auth.AudienciaCliente}, nil
	}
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

	enlazar(t, e, "100001", uMia)
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy)
	_, err := at.Registrar(e.ctx, normalizada(t, "100001", ahoraPrueba.Add(-time.Minute)))
	requiere(t, err)

	mux := http.NewServeMux()
	procesamiento.NuevaLectura(proy, e.store, e.version, nil).Routes(mux, autenticadorInterno{})
	pedirCon := func(id, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/viajes/"+id+"/posiciones", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	pedir := func(id string) *httptest.ResponseRecorder { return pedirCon(id, "interno") }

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

	// Audiencia Cliente: el cliente_id del viaje en la proyección debe ser el del tenant.
	if wc := pedirCon(viajeID, "cliente:c-"+viajeID); wc.Code != 200 || wc.Body.String() != w.Body.String() {
		t.Fatalf("cliente dueño: %d %s", wc.Code, wc.Body)
	}
	if wc := pedirCon(viajeID, "cliente:otro"); wc.Code != 404 {
		t.Fatalf("cliente ajeno: status = %d", wc.Code)
	}
	if wc := pedirCon("33333333-3333-4333-8333-333333333333", "cliente:otro"); wc.Code != 404 {
		t.Fatalf("cliente, viaje inexistente: status = %d", wc.Code)
	}
	if wr := pedirCon(viajeID, "reaccion"); wr.Code != 403 {
		t.Fatalf("reaccion: status = %d", wr.Code)
	}

	// Un viaje cerrado responde 200 con lista vacía.
	requiere(t, enviar(t, e, proy, "viaje.estado_cambiado",
		`{"viaje_id":"`+viajeID+`","a_estado":"CERRADO","cambiado_en":"2026-12-03T22:00:00Z"}`))
	if w := pedir(viajeID); w.Code != 200 || !strings.Contains(w.Body.String(), `"posiciones":[]`) {
		t.Fatalf("viaje no en curso: %d %s", w.Code, w.Body)
	}
}

// La caché del mapa se invalida con un evento del roster, contra la base real
// (DEC-175 #1): la unidad que se desactiva deja de salir en la siguiente lectura
// sin esperar el tope. Falla si ProyeccionEnlace no sube la versión.
func TestListarCacheInvalidatedByUnidadEvent(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const (
		viajeID = "11111111-1111-4111-8111-111111111111"
		unidad  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
	)
	viaje(t, e, proy, viajeID, "EN_TRANSITO", "2026-12-03T11:00:00Z", unidad)
	enlazar(t, e, "100001", unidad)
	_, err := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy).Registrar(e.ctx, normalizada(t, "100001", ahoraPrueba.Add(-time.Minute)))
	requiere(t, err)

	l := procesamiento.NuevaLectura(proy, e.store, e.version, nil)
	listar := func() int {
		t.Helper()
		res, err := l.Listar(e.ctx, uuid.MustParse(viajeID))
		requiere(t, err)
		return len(res.Posiciones)
	}
	if n := listar(); n != 1 {
		t.Fatalf("antes del evento: %d posiciones, se esperaba 1", n)
	}
	requiere(t, unidadEv(t, e, enlaces(e), unidad, "veh-100001", false, ahoraPrueba.Add(-time.Second)))
	if n := listar(); n != 0 {
		t.Fatalf("tras desactivar la unidad: %d posiciones, se esperaba 0 (la caché no se invalidó)", n)
	}
}
