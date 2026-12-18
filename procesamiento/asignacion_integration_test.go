package procesamiento_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	platformpgxpool "github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
	"github.com/google/uuid"
)

func proyeccion(e *entorno) *procesamiento.ProyeccionAsignacion {
	return procesamiento.NuevaProyeccionAsignacion(&platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol}, e.version)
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

// enCurso devuelve el viaje en curso de la unidad; falla si no hay.
func enCurso(t *testing.T, e *entorno, p *procesamiento.ProyeccionAsignacion, unidad string) procesamiento.UnidadViaje {
	t.Helper()
	v, ok, err := p.ViajeEnCurso(e.ctx, unidad)
	requiere(t, err)
	if !ok {
		t.Fatalf("unidad %s: se esperaba un viaje en curso", unidad)
	}
	return v
}

func sinViaje(t *testing.T, e *entorno, p *procesamiento.ProyeccionAsignacion, unidad string) {
	t.Helper()
	v, ok, err := p.ViajeEnCurso(e.ctx, unidad)
	if err != nil || ok {
		t.Fatalf("unidad %s: (%+v, %v, %v); se esperaba sin viaje y sin error", unidad, v, ok, err)
	}
}

// viaje siembra un viaje asignado a unidades en el estado dado, con asignada_en = hora.
func viaje(t *testing.T, e *entorno, p *procesamiento.ProyeccionAsignacion, id, estado, hora string, unidades ...string) {
	t.Helper()
	requiere(t, enviar(t, e, p, "viaje.creado",
		fmt.Sprintf(`{"viaje_id":%q,"estado":"APROBADO","cliente_id":"c-%s","creado_en":"2026-12-03T09:00:00Z"}`, id, id)))
	ids, _ := json.Marshal(unidades)
	requiere(t, enviar(t, e, p, "viaje.asignado",
		fmt.Sprintf(`{"viaje_id":%q,"unidades_ids":%s,"asignada_en":%q}`, id, ids, hora)))
	if estado != "ASIGNADO" {
		requiere(t, enviar(t, e, p, "viaje.estado_cambiado",
			fmt.Sprintf(`{"viaje_id":%q,"a_estado":%q,"cambiado_en":"2026-12-03T20:00:00Z"}`, id, estado)))
	}
}

// fila lee la proyección cruda de un viaje, sin pasar por el filtro de en curso.
func fila(t *testing.T, e *entorno, viajeID string) (estado string, unidades []string, marcas map[string]time.Time) {
	t.Helper()
	requiere(t, e.pool.QueryRow(e.ctx,
		`SELECT estado, unidades_ids, asignada_en FROM procesamiento.unidad_viaje WHERE viaje_id = $1`, viajeID).
		Scan(&estado, &unidades, &marcas))
	return
}

func hora(t *testing.T, s string) time.Time {
	t.Helper()
	h, err := time.Parse(time.RFC3339, s)
	requiere(t, err)
	return h
}

func TestProyeccionCreadoAsignadoGuardaMarcas(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, enviar(t, e, p, "viaje.asignado", payloadAsignado))

	estado, unidades, marcas := fila(t, e, "v1")
	if estado != "ASIGNADO" || !slices.Equal(unidades, []string{"u1", "u2"}) {
		t.Fatalf("fila: %s %v", estado, unidades)
	}
	for _, u := range unidades {
		if !marcas[u].Equal(hora(t, "2026-12-03T11:00:00Z")) {
			t.Errorf("marca de %s = %v", u, marcas[u])
		}
	}
	// Asignado no cuenta como en curso.
	sinViaje(t, e, p, "u1")
}

func TestProyeccionReasignacionConservaMarcaDeLaQuePermanece(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, enviar(t, e, p, "viaje.asignado", payloadAsignado)) // u1, u2 a las 11:00
	requiere(t, enviar(t, e, p, "viaje.reasignado",
		`{"viaje_id":"v1","unidades_ids":["u2","u3"],"reasignado_en":"2026-12-03T12:00:00Z"}`))

	_, unidades, marcas := fila(t, e, "v1")
	if !slices.Equal(unidades, []string{"u2", "u3"}) || len(marcas) != 2 {
		t.Fatalf("escolta %v marcas %v", unidades, marcas)
	}
	if !marcas["u2"].Equal(hora(t, "2026-12-03T11:00:00Z")) {
		t.Errorf("u2 permanece: conserva 11:00, tiene %v", marcas["u2"])
	}
	if !marcas["u3"].Equal(hora(t, "2026-12-03T12:00:00Z")) {
		t.Errorf("u3 entra: 12:00, tiene %v", marcas["u3"])
	}
}

func TestProyeccionReasignacionReemplazaEscolta(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, enviar(t, e, p, "viaje.asignado", payloadAsignado))
	requiere(t, enviar(t, e, p, "viaje.reasignado", payloadReasignado))
	requiere(t, enviar(t, e, p, "viaje.estado_cambiado", payloadEstado))

	if v := enCurso(t, e, p, "u3"); !slices.Equal(v.UnidadesIDs, []string{"u3"}) || v.Estado != "EN_TRANSITO" {
		t.Fatalf("tras reasignar: %+v", v)
	}
	for _, saliente := range []string{"u1", "u2"} {
		sinViaje(t, e, p, saliente)
	}
}

func TestProyeccionEstadoEnCursoYTerminal(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	requiere(t, enviar(t, e, p, "viaje.asignado", payloadAsignado))
	requiere(t, enviar(t, e, p, "viaje.estado_cambiado", payloadEstado))

	if v := enCurso(t, e, p, "u1"); v.Estado != "EN_TRANSITO" || v.ClienteID != "c1" {
		t.Fatalf("estado = %+v", v)
	}

	// Un viaje terminal no cuenta aunque la escolta siga en la fila.
	requiere(t, enviar(t, e, p, "viaje.estado_cambiado",
		`{"viaje_id":"v1","a_estado":"CERRADO","cambiado_en":"2026-12-03T14:00:00Z"}`))
	sinViaje(t, e, p, "u1")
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

	if _, unidades, _ := fila(t, e, "v1"); !slices.Equal(unidades, []string{"u3"}) {
		t.Fatalf("el duplicado reaplicó la asignación: %v", unidades)
	}
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.inbox_evento`).Scan(&n))
	if n != 3 {
		t.Fatalf("inbox_evento = %d filas; se esperaban 3", n)
	}
}

// Una reentrega sube la versión aunque no cambie nada: si el commit anterior se
// aplicó y su respuesta se perdió, es el único aviso a la caché del mapa
// (DEC-176 #1). Falla si el duplicado sale sin subirla.
func TestProyeccionDuplicadoSubeLaVersion(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	requiere(t, enviar(t, e, p, "viaje.creado", payloadCreado))
	asignado := bus.Sobre{EventoID: uuid.NewString(), Tipo: "viaje.asignado", Payload: []byte(payloadAsignado)}
	requiere(t, p.Procesar(e.ctx, asignado))

	antes := e.version.Load()
	requiere(t, p.Procesar(e.ctx, asignado)) // mismo evento_id
	if despues := e.version.Load(); despues <= antes {
		t.Fatalf("versión %d tras el duplicado; debía subir de %d", despues, antes)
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
	if _, unidades, _ := fila(t, e, "v1"); !slices.Equal(unidades, []string{"u1", "u2"}) {
		t.Fatalf("tras el reintento: escolta %v", unidades)
	}
}

func TestViajeEnCursoSinViaje(t *testing.T) {
	e := preparar(t)
	sinViaje(t, e, proyeccion(e), "u-sin-viaje")
}

func TestViajeEnCursoSoloCuentanLosEnCurso(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	for i, est := range []string{"ASIGNADO", "APTO_PARA_SALIDA", "EN_EMBARQUE", "EN_TRANSITO", "EN_DESTINO", "EN_DESCARGA", "CERRADO"} {
		u := fmt.Sprintf("u-%d", i)
		viaje(t, e, p, fmt.Sprintf("v-%d", i), est, "2026-12-03T11:00:00Z", u)
		_, ok, err := p.ViajeEnCurso(e.ctx, u)
		requiere(t, err)
		if want := i >= 2 && i <= 5; ok != want {
			t.Errorf("%s: en curso = %v; se esperaba %v", est, ok, want)
		}
	}
}

func TestViajeEnCursoConDosActivosDevuelveElEnCurso(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	// El ASIGNADO se asignó antes, pero solo el otro está en curso.
	viaje(t, e, p, "va", "ASIGNADO", "2026-12-03T10:00:00Z", "u9")
	viaje(t, e, p, "vb", "EN_TRANSITO", "2026-12-03T12:00:00Z", "u9")
	if v := enCurso(t, e, p, "u9"); v.ViajeID != "vb" {
		t.Fatalf("viaje = %s; se esperaba vb", v.ViajeID)
	}
}

func TestViajeEnCursoConDosEnCursoDevuelveElAsignadoPrimero(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	viaje(t, e, p, "va", "EN_TRANSITO", "2026-12-03T12:00:00Z", "u9")
	viaje(t, e, p, "vb", "EN_EMBARQUE", "2026-12-03T10:00:00Z", "u9")
	if v := enCurso(t, e, p, "u9"); v.ViajeID != "vb" {
		t.Fatalf("viaje = %s; se esperaba vb (asignado primero a u9)", v.ViajeID)
	}
}

func TestViajeEnCursoDesempataPorLaMarcaDeLaUnidad(t *testing.T) {
	e := preparar(t)
	p := proyeccion(e)
	// va se asignó antes a u1, pero u9 entró a va tarde por reasignación;
	// vb tiene a u9 desde las 10:00. Para u9 gana vb.
	viaje(t, e, p, "va", "EN_TRANSITO", "2026-12-03T08:00:00Z", "u1")
	requiere(t, enviar(t, e, p, "viaje.reasignado",
		`{"viaje_id":"va","unidades_ids":["u1","u9"],"reasignado_en":"2026-12-03T13:00:00Z"}`))
	viaje(t, e, p, "vb", "EN_TRANSITO", "2026-12-03T10:00:00Z", "u9")
	if v := enCurso(t, e, p, "u9"); v.ViajeID != "vb" {
		t.Fatalf("viaje = %s; se esperaba vb", v.ViajeID)
	}
}
