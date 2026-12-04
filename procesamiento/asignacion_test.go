package procesamiento_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/estados"
	"github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/registro"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

// Payloads con la forma que operacion serializa a mano (internal/viajes y
// internal/asignacion de pf-svc-operacion).
const (
	payloadCreado = `{"viaje_id":"v1","estado":"APROBADO","cliente_id":"c1","origen":"X","creado_en":"2026-12-03T10:00:00Z"}`
	// asignada_en, no asignado_en del proto.
	payloadAsignado   = `{"viaje_id":"v1","unidades_ids":["u1","u2"],"asignada_en":"2026-12-03T11:00:00Z"}`
	payloadReasignado = `{"viaje_id":"v1","unidades_ids":["u3"],"motivo":"falla","reasignado_en":"2026-12-03T12:00:00Z"}`
	payloadEstado     = `{"viaje_id":"v1","de_estado":"ASIGNADO","a_estado":"EN_TRANSITO","cambiado_en":"2026-12-03T13:00:00Z","causa":"x"}`
)

func decodificar(t *testing.T, tipo, payload string) procesamiento.Cambio {
	t.Helper()
	c, err := procesamiento.DecodificarCambio(tipo, []byte(payload))
	if err != nil {
		t.Fatalf("DecodificarCambio(%s): %v", tipo, err)
	}
	return c
}

func TestDecodificarCambioFormaDeOperacion(t *testing.T) {
	c := decodificar(t, "viaje.asignado", payloadAsignado)
	if !slices.Equal(c.UnidadesIDs, []string{"u1", "u2"}) || c.En.IsZero() {
		t.Fatalf("viaje.asignado debe leer unidades_ids y asignada_en: %+v", c)
	}
	if c := decodificar(t, "viaje.estado_cambiado", payloadEstado); c.Estado != "EN_TRANSITO" {
		t.Fatalf("estado = %q; se esperaba a_estado", c.Estado)
	}
	// Campos extra de viaje.* se ignoran sin fallar.
	decodificar(t, "viaje.reasignado", payloadReasignado)
}

func TestDecodificarCambioInvalido(t *testing.T) {
	casos := map[string]struct{ tipo, payload string }{
		"json roto":          {"viaje.creado", `{`},
		"sin viaje_id":       {"viaje.creado", `{"cliente_id":"c","estado":"APROBADO","creado_en":"2026-12-03T10:00:00Z"}`},
		"creado sin cliente": {"viaje.creado", `{"viaje_id":"v1","estado":"APROBADO","creado_en":"2026-12-03T10:00:00Z"}`},
		"sin marca":          {"viaje.asignado", `{"viaje_id":"v1","unidades_ids":["u1"]}`},
	}
	for nombre, c := range casos {
		if _, err := procesamiento.DecodificarCambio(c.tipo, []byte(c.payload)); !errors.Is(err, procesamiento.ErrPayloadInvalido) {
			t.Errorf("%s: err = %v; se esperaba ErrPayloadInvalido", nombre, err)
		}
	}
	// Un estado que el contrato no lista no es payload inválido: es reintentable.
	_, err := procesamiento.DecodificarCambio("viaje.estado_cambiado", []byte(`{"viaje_id":"v1","a_estado":"VOLANDO","cambiado_en":"2026-12-03T10:00:00Z"}`))
	if !errors.Is(err, procesamiento.ErrEstadoFueraDeContrato) || errors.Is(err, procesamiento.ErrPayloadInvalido) {
		t.Errorf("estado inventado: err = %v; se esperaba ErrEstadoFueraDeContrato", err)
	}
	if _, err := procesamiento.DecodificarCambio("viaje.cerrado", []byte(`{"viaje_id":"v1"}`)); !errors.Is(err, procesamiento.ErrTipoNoSoportado) {
		t.Errorf("viaje.cerrado: err = %v; se esperaba ErrTipoNoSoportado", err)
	}
}

func TestAplicarCambioSecuencia(t *testing.T) {
	aplicar := func(actual *procesamiento.UnidadViaje, tipo, payload string) procesamiento.UnidadViaje {
		t.Helper()
		n, err := procesamiento.AplicarCambio(actual, decodificar(t, tipo, payload))
		if err != nil {
			t.Fatalf("AplicarCambio(%s): %v", tipo, err)
		}
		return n
	}

	v := aplicar(nil, "viaje.creado", payloadCreado)
	if v.ClienteID != "c1" || v.Estado != "APROBADO" || len(v.UnidadesIDs) != 0 || v.EscoltaEn != nil {
		t.Fatalf("creado: %+v", v)
	}
	// Un creado repetido no pisa la fila.
	if r := aplicar(&v, "viaje.creado", `{"viaje_id":"v1","estado":"APROBADO","cliente_id":"otro","creado_en":"2026-12-04T10:00:00Z"}`); r.ClienteID != "c1" {
		t.Fatalf("creado repetido cambió el cliente: %+v", r)
	}

	v = aplicar(&v, "viaje.asignado", payloadAsignado)
	if v.Estado != string(estados.EstadoAsignado) || !slices.Equal(v.UnidadesIDs, []string{"u1", "u2"}) || v.EscoltaEn == nil {
		t.Fatalf("asignado: %+v", v)
	}

	// Reasignar reemplaza la escolta completa y no toca el estado.
	v = aplicar(&v, "viaje.reasignado", payloadReasignado)
	if v.Estado != string(estados.EstadoAsignado) || !slices.Equal(v.UnidadesIDs, []string{"u3"}) {
		t.Fatalf("reasignado: %+v", v)
	}

	v = aplicar(&v, "viaje.estado_cambiado", payloadEstado)
	if v.Estado != "EN_TRANSITO" || !slices.Equal(v.UnidadesIDs, []string{"u3"}) {
		t.Fatalf("estado_cambiado: %+v", v)
	}
	if v.CreadoEn != time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC) {
		t.Fatalf("creado_en no debe cambiar: %v", v.CreadoEn)
	}
}

func TestAplicarCambioSinCreadoFalla(t *testing.T) {
	for tipo, payload := range map[string]string{
		"viaje.asignado":        payloadAsignado,
		"viaje.reasignado":      payloadReasignado,
		"viaje.estado_cambiado": payloadEstado,
	} {
		if _, err := procesamiento.AplicarCambio(nil, decodificar(t, tipo, payload)); !errors.Is(err, procesamiento.ErrViajeDesconocido) {
			t.Errorf("%s sin creado: err = %v; se esperaba ErrViajeDesconocido", tipo, err)
		}
	}
}

// Los tipos que se consumen deben existir en el registro del contrato fijado.
// No se afirma quién es consumidor durable: ver el bloqueo contractual del PR.
func TestTiposViajeEstanEnElRegistro(t *testing.T) {
	for _, tipo := range procesamiento.TiposViaje {
		if v, ok := registro.VersionDe(tipo); !ok || v != 1 {
			t.Errorf("%s: versión %d registrada=%v; se esperaba v1 registrada", tipo, v, ok)
		}
	}
}

func TestAplicarCambioMarcasDeAsignacion(t *testing.T) {
	creado, err := procesamiento.AplicarCambio(nil, decodificar(t, "viaje.creado", payloadCreado))
	if err != nil {
		t.Fatal(err)
	}
	v, err := procesamiento.AplicarCambio(&creado, decodificar(t, "viaje.asignado", payloadAsignado))
	if err != nil {
		t.Fatal(err)
	}
	a11 := time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC)
	if len(v.AsignadaEn) != 2 || !v.AsignadaEn["u1"].Equal(a11) || !v.AsignadaEn["u2"].Equal(a11) {
		t.Fatalf("asignado: %v", v.AsignadaEn)
	}

	// u2 permanece (conserva 11:00), u3 entra (12:00), u1 sale (se descarta).
	v, err = procesamiento.AplicarCambio(&v, decodificar(t, "viaje.reasignado",
		`{"viaje_id":"v1","unidades_ids":["u2","u3"],"reasignado_en":"2026-12-03T12:00:00Z"}`))
	if err != nil {
		t.Fatal(err)
	}
	a12 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	if len(v.AsignadaEn) != 2 || !v.AsignadaEn["u2"].Equal(a11) || !v.AsignadaEn["u3"].Equal(a12) {
		t.Fatalf("reasignado: %v", v.AsignadaEn)
	}
}
