package procesamiento_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	platformpgxpool "github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
	"github.com/google/uuid"
)

func proyeccion(e *entorno) *procesamiento.ProyeccionAsignacion {
	return procesamiento.NuevaProyeccionAsignacion(&platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol})
}

// enviar entrega un evento con un evento_id nuevo, como lo haría el bus.
func enviar(t *testing.T, e *entorno, p *procesamiento.ProyeccionAsignacion, tipo, payload string) error {
	t.Helper()
	return p.Procesar(e.ctx, bus.Sobre{EventoID: uuid.NewString(), Tipo: tipo, Payload: []byte(payload)})
}

func requiere(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestProyeccionCreadoAsignadoYViajeVigente(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)

	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, enviar(t, e, p, "viaje.asignado", payloadAsignado))

	for _, unidad := range []string{"u1", "u2"} {
		v, err := p.ViajeVigente(e.ctx, unidad)
		requiere(t, err)
		if v.ViajeID != "v1" || v.ClienteID != "c1" || v.Estado != "ASIGNADO" {
			t.Fatalf("unidad %s: %+v", unidad, v)
		}
	}
}

func TestProyeccionReasignacionReemplazaEscolta(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, enviar(t, e, p, "viaje.asignado", payloadAsignado))
	requiere(t, enviar(t, e, p, "viaje.reasignado", payloadReasignado))

	v, err := p.ViajeVigente(e.ctx, "u3")
	requiere(t, err)
	if !slices.Equal(v.UnidadesIDs, []string{"u3"}) || v.Estado != "ASIGNADO" {
		t.Fatalf("tras reasignar: %+v", v)
	}
	for _, saliente := range []string{"u1", "u2"} {
		if _, err := p.ViajeVigente(e.ctx, saliente); !errors.Is(err, procesamiento.ErrSinViajeVigente) {
			t.Errorf("unidad %s ya no está en la escolta: err = %v", saliente, err)
		}
	}
}

func TestProyeccionEstadoDesdeAsignadoYTerminal(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, enviar(t, e, p, "viaje.asignado", payloadAsignado))
	requiere(t, enviar(t, e, p, "viaje.estado_cambiado", payloadEstado))

	v, err := p.ViajeVigente(e.ctx, "u1")
	requiere(t, err)
	if v.Estado != "EN_TRANSITO" {
		t.Fatalf("estado = %s", v.Estado)
	}

	// Un viaje terminal deja de ser vigente aunque la escolta siga en la fila.
	requiere(t, enviar(t, e, p, "viaje.estado_cambiado",
		`{"viaje_id":"v1","a_estado":"CERRADO","cambiado_en":"2026-12-03T14:00:00Z"}`))
	if _, err := p.ViajeVigente(e.ctx, "u1"); !errors.Is(err, procesamiento.ErrSinViajeVigente) {
		t.Fatalf("viaje cerrado: err = %v; se esperaba ErrSinViajeVigente", err)
	}
}

func TestProyeccionDuplicadoEsNoOp(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))

	asignado := bus.Sobre{EventoID: uuid.NewString(), Tipo: "viaje.asignado", Payload: []byte(payloadAsignado)}
	requiere(t, p.Procesar(e.ctx, asignado))
	requiere(t, enviar(t, e, p, "viaje.reasignado", payloadReasignado))
	// Re-entrega del mismo evento_id: no debe revertir la reasignación posterior.
	requiere(t, p.Procesar(e.ctx, asignado))

	v, err := p.ViajeVigente(e.ctx, "u3")
	requiere(t, err)
	if !slices.Equal(v.UnidadesIDs, []string{"u3"}) {
		t.Fatalf("el duplicado reaplicó la asignación: %+v", v)
	}
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.inbox_evento`).Scan(&n))
	if n != 3 {
		t.Fatalf("inbox_evento = %d filas; se esperaban 3", n)
	}
}

func TestProyeccionAsignadoSinCreadoFallaYReintenta(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)

	sobre := bus.Sobre{EventoID: uuid.NewString(), Tipo: "viaje.asignado", Payload: []byte(payloadAsignado)}
	if err := p.Procesar(e.ctx, sobre); !errors.Is(err, procesamiento.ErrViajeDesconocido) {
		t.Fatalf("err = %v; se esperaba ErrViajeDesconocido", err)
	}
	// No dejó fila ni marca de inbox: el reintento con el mismo evento aplica.
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.unidad_viaje`).Scan(&n))
	if n != 0 {
		t.Fatalf("no debía crearse fila: %d", n)
	}
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, p.Procesar(e.ctx, sobre))
	if _, err := p.ViajeVigente(e.ctx, "u1"); err != nil {
		t.Fatalf("tras el reintento: %v", err)
	}
}

func TestViajeVigenteSinViaje(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	if _, err := p.ViajeVigente(e.ctx, "u-sin-viaje"); !errors.Is(err, procesamiento.ErrSinViajeVigente) {
		t.Fatalf("err = %v; se esperaba ErrSinViajeVigente", err)
	}
}

func TestViajeVigenteAmbiguo(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	for _, id := range []string{"va", "vb"} {
		requiere(t, enviar(t, e, p, "viaje.creado",
			`{"viaje_id":"`+id+`","estado":"APROBADO","cliente_id":"c1","creado_en":"2026-12-03T10:00:00Z"}`))
		requiere(t, enviar(t, e, p, "viaje.asignado",
			`{"viaje_id":"`+id+`","unidades_ids":["u9"],"asignada_en":"2026-12-03T11:00:00Z"}`))
	}
	if _, err := p.ViajeVigente(e.ctx, "u9"); !errors.Is(err, procesamiento.ErrViajeVigenteAmbiguo) {
		t.Fatalf("err = %v; se esperaba ErrViajeVigenteAmbiguo", err)
	}
}
