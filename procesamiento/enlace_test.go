package procesamiento

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
)

func TestDecodificarEnlace(t *testing.T) {
	// snake_case (nombres del .proto) y camelCase (protojson) dan lo mismo.
	for nombre, js := range map[string]string{
		"snake": `{"enlace_id":"e1","fuente":"motive","vehicle_id":"m1","vehiculo_id":"v1","vigente_desde":"2026-12-01T00:00:00Z","vigente_hasta":"2026-12-02T00:00:00Z","causa":"cambio","cambiado_en":"2026-12-02T00:00:00Z","campo_nuevo":1}`,
		"camel": `{"enlaceId":"e1","fuente":"motive","vehicleId":"m1","vehiculoId":"v1","vigenteDesde":"2026-12-01T00:00:00Z","vigenteHasta":"2026-12-02T00:00:00Z","causa":"cambio","cambiadoEn":"2026-12-02T00:00:00Z"}`,
	} {
		e, err := DecodificarEnlace([]byte(js))
		if err != nil || e.EnlaceID != "e1" || e.VehicleID != "m1" || e.VehiculoID != "v1" || e.VigenteHasta == nil ||
			!e.VigenteDesde.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) {
			t.Errorf("%s: %+v, %v", nombre, e, err)
		}
	}
	e, err := DecodificarEnlace([]byte(`{"enlace_id":"e1","fuente":"motive","vehicle_id":"m1","vehiculo_id":"v1","vigente_desde":"2026-12-01T00:00:00Z","cambiado_en":"2026-12-01T00:00:00Z"}`))
	if err != nil || e.VigenteHasta != nil {
		t.Errorf("abierta: %+v, %v", e, err)
	}
	for nombre, js := range map[string]string{
		"no es json":           `{`,
		"sin enlace_id":        `{"fuente":"motive","vehicle_id":"m","vehiculo_id":"v","vigente_desde":"2026-12-01T00:00:00Z","cambiado_en":"2026-12-01T00:00:00Z"}`,
		"sin vehicle_id":       `{"enlace_id":"e","fuente":"motive","vehiculo_id":"v","vigente_desde":"2026-12-01T00:00:00Z","cambiado_en":"2026-12-01T00:00:00Z"}`,
		"sin vigente_desde":    `{"enlace_id":"e","fuente":"motive","vehicle_id":"m","vehiculo_id":"v","cambiado_en":"2026-12-01T00:00:00Z"}`,
		"sin cambiado_en":      `{"enlace_id":"e","fuente":"motive","vehicle_id":"m","vehiculo_id":"v","vigente_desde":"2026-12-01T00:00:00Z"}`,
		"hasta antes de desde": `{"enlace_id":"e","fuente":"motive","vehicle_id":"m","vehiculo_id":"v","vigente_desde":"2026-12-02T00:00:00Z","vigente_hasta":"2026-12-01T00:00:00Z","cambiado_en":"2026-12-01T00:00:00Z"}`,
	} {
		if _, err := DecodificarEnlace([]byte(js)); !errors.Is(err, ErrPayloadInvalido) {
			t.Errorf("%s: quería ErrPayloadInvalido, obtuve %v", nombre, err)
		}
	}
}

func TestDecodificarEstadoUnidad(t *testing.T) {
	u, err := DecodificarEstadoUnidad([]byte(`{"unidad_id":"u1","vehiculo_id":"v1","activa":true,"cambiada_en":"2026-12-01T00:00:00Z"}`))
	if err != nil || u.UnidadID != "u1" || !u.Activa {
		t.Errorf("%+v, %v", u, err)
	}
	u, err = DecodificarEstadoUnidad([]byte(`{"unidadId":"u1","vehiculoId":"v1","cambiadaEn":"2026-12-01T00:00:00Z"}`))
	if err != nil || u.Activa { // activa ausente = false
		t.Errorf("camel sin activa: %+v, %v", u, err)
	}
	for nombre, js := range map[string]string{
		"sin unidad_id":   `{"vehiculo_id":"v","cambiada_en":"2026-12-01T00:00:00Z"}`,
		"sin vehiculo_id": `{"unidad_id":"u","cambiada_en":"2026-12-01T00:00:00Z"}`,
		"sin cambiada_en": `{"unidad_id":"u","vehiculo_id":"v"}`,
	} {
		if _, err := DecodificarEstadoUnidad([]byte(js)); !errors.Is(err, ErrPayloadInvalido) {
			t.Errorf("%s: %v", nombre, err)
		}
	}
}

type vistosFalso struct{ llamadas int }

func (f *vistosFalso) VehiculosSinEnlazar(context.Context, string, int) ([]VehiculoVisto, bool, error) {
	f.llamadas++
	return nil, false, nil
}

type autenticadorToken struct{}

func (autenticadorToken) VerifyToken(_ context.Context, t string) (*auth.Claims, error) {
	if t == "cliente" {
		return &auth.Claims{Subject: "c", Rol: "cliente", Audiencia: auth.AudienciaCliente}, nil
	}
	if t == "cliente-con-rol-permitido" { // rol de la lista, pero audiencia Cliente
		return &auth.Claims{Subject: "c", Rol: "administrador", Audiencia: auth.AudienciaCliente}, nil
	}
	return &auth.Claims{Subject: "s", Rol: t, Audiencia: auth.AudienciaInterno}, nil
}

// Los guardas corren antes de tocar la base: un rol sin facultad no consulta.
func TestSinEnlazarGuardas(t *testing.T) {
	f := &vistosFalso{}
	mux := http.NewServeMux()
	nuevaLecturaSinEnlazar(f, nil).Routes(mux, autenticadorToken{})
	pedir := func(token, query string) int {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/vehiculos-motive/sin-enlazar"+query, nil)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code
	}
	for token, quiere := range map[string]int{
		"administrador": 200, "coordinador": 200, "jefe_operativo": 200,
		"monitorista": 403, "supervisor": 403, "ejecutivo": 403, "reaccion": 403, "cotizacion": 403, "cliente": 403, "cliente-con-rol-permitido": 403, "rol-nuevo": 403, "": 401,
	} {
		if got := pedir(token, ""); got != quiere {
			t.Errorf("%q: %d, quería %d", token, got, quiere)
		}
	}
	if f.llamadas != 3 {
		t.Errorf("la base se consultó %d veces, quería 3 (solo los tres roles)", f.llamadas)
	}
	if got := pedir("administrador", "?cursor=***"); got != 400 {
		t.Errorf("cursor inválido: %d", got)
	}
	mux2 := http.NewServeMux()
	nuevaLecturaSinEnlazar(f, nil).Routes(mux2, nil)
	w := httptest.NewRecorder()
	mux2.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/vehiculos-motive/sin-enlazar", nil))
	if w.Code != 404 {
		t.Errorf("sin autenticador la ruta no debe montarse: %d", w.Code)
	}
}

// despachar acusa (nil) solo payload malformado y tipo sin proyección. Un estado
// de viaje fuera del contrato es deriva de versión: se devuelve el error para que
// el bus lo reintente y, agotado, lo cuarentene (reproducible al actualizar).
func TestDespacharAcusaSoloLoPermanente(t *testing.T) {
	d := despachar(&ProyeccionAsignacion{}, &ProyeccionEnlace{}, &ProyeccionParametro{}) // decodifican antes de tocar la base
	sobre := func(tipo, payload string) bus.Sobre {
		return bus.Sobre{EventoID: "ev", Tipo: tipo, Payload: []byte(payload)}
	}

	for nombre, s := range map[string]bus.Sobre{
		"malformado":                sobre("viaje.creado", `no es json`),
		"enlace inválido":           sobre(TipoEnlaceMotive, `{"enlace_id":""}`),
		"tipo no soportado":         sobre("viaje.cerrado", `{}`),
		"parámetro sin cambiado_en": sobre(TipoParametro, `{"nombre":"alerta_sin_senal","valor_segundos":30}`),
	} {
		if err := d(context.Background(), s); err != nil {
			t.Errorf("%s: se debía acusar (nil), devolvió %v", nombre, err)
		}
	}

	err := d(context.Background(), sobre("viaje.creado",
		`{"viaje_id":"v1","estado":"ESTADO_NUEVO","cliente_id":"c1","creado_en":"2026-12-03T09:00:00Z"}`))
	if !errors.Is(err, ErrEstadoFueraDeContrato) || errors.Is(err, ErrPayloadInvalido) {
		t.Fatalf("estado fuera del contrato: error %v, quería ErrEstadoFueraDeContrato (reintentable)", err)
	}
}
