package procesamiento_test

import (
	"context"
	"slices"
	"testing"
	"time"

	platformpgxpool "github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

const (
	viajeB = "bbbbbbbb-0000-4000-8000-000000000002"
	unid3  = "11111111-0000-4000-8000-000000000003"
	unid4  = "11111111-0000-4000-8000-000000000004"
)

// detectorConCanal arma un detector cuyo sondeo y canal son el mismo SondeoExitoso.
func detectorConCanal(t *testing.T, e *entorno, r *relojMutable, s *procesamiento.SondeoExitoso) *procesamiento.Detector {
	t.Helper()
	pool := &platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol}
	d, err := procesamiento.NuevoDetector(pool, proyeccion(e), e.store, r, s, 0, nil)
	requiere(t, err)
	c, err := procesamiento.NuevoCanal(s, r, nil)
	requiere(t, err)
	d.Canal = c
	return d
}

func sondeoEn(t time.Time) *procesamiento.SondeoExitoso {
	s := &procesamiento.SondeoExitoso{}
	s.Marcar(t)
	return s
}

// Un fallo de consulta suprime la apertura aunque el sondeo previo sea reciente,
// y al volver el canal (consulta buena y ciclo exitoso) la condición se abre.
func TestCanalCicloFallidoSuprimeYAlVolverAbre(t *testing.T) {
	e := preparar(t)
	r := &relojMutable{t: ahoraPrueba}
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	s := sondeoEn(ahoraPrueba)
	s.FijarFallo(true)
	d := detectorConCanal(t, e, r, s)
	requiere(t, d.Evaluar(e.ctx))
	if got := salidas(t, e); len(got) != 0 {
		t.Fatalf("con el último ciclo en error no se abre: %v", tipos(got))
	}
	s.FijarFallo(false)
	s.Marcar(ahoraPrueba)
	requiere(t, d.Evaluar(e.ctx))
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado"}) {
		t.Fatalf("con el canal sano la unidad sin señal sí se abre: %v", got)
	}
}

type canalFijoInt struct{ e procesamiento.EstadoCanal }

func (c *canalFijoInt) Estado(context.Context) (procesamiento.EstadoCanal, error) { return c.e, nil }

// Una condición ya abierta no se cierra por la caída del canal ni se reevalúa al
// volver (DEC-170 #3, #14c), y un viaje nuevo no abre mientras el canal siga caído.
func TestCanalCaidoNoCierraLasAbiertasNiAbreNuevas(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	d := detectorConSondeo(t, e, ahoraPrueba, sondeoEn(ahoraPrueba))
	canal := &canalFijoInt{}
	d.Canal = canal
	requiere(t, d.Evaluar(e.ctx))
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado"}) {
		t.Fatalf("precondición: %v", got)
	}

	canal.e = procesamiento.EstadoCanal{Caido: true, Desde: ahoraPrueba}
	enTransito(t, e, viajeB, unid3)
	enMarcha(t, e, unid3, ahoraPrueba.Add(-120*time.Second))
	requiere(t, d.Evaluar(e.ctx))
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado"}) {
		t.Fatalf("caído: ni cierra la abierta ni abre la del viaje nuevo: %v", got)
	}
	var tipo string
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT tipo FROM procesamiento.sin_senal_viaje WHERE viaje_id = $1`, viajeA).Scan(&tipo))
	if tipo != procesamiento.TipoSinSenalDetectado {
		t.Fatalf("la condición abierta sigue abierta: %s", tipo)
	}

	canal.e = procesamiento.EstadoCanal{}
	requiere(t, d.Evaluar(e.ctx))
	got := tipos(salidas(t, e))
	if len(got) != 2 || got[0] != "sin_senal.detectado" || got[1] != "sin_senal.detectado" {
		t.Fatalf("al volver no se cierra la abierta y se abre la del viaje nuevo: %v", got)
	}
}

func TestStoreTieneGPSEnlazado(t *testing.T) {
	e := preparar(t)
	enMarcha(t, e, unid1, ahoraPrueba) // enlaza el vehículo de unid1
	if ok, err := e.store.TieneGPSEnlazado(e.ctx, unid1); err != nil || !ok {
		t.Fatalf("unid1 con vehículo vigente: %v %v", ok, err)
	}
	if ok, err := e.store.TieneGPSEnlazado(e.ctx, unid4); err != nil || ok {
		t.Fatalf("unid4 sin enlace: %v %v", ok, err)
	}
}

func unidadesSinSenal(t *testing.T, e *entorno, viaje string) (string, []string) {
	t.Helper()
	var tipo string
	var us []string
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT tipo, unidades_sin_senal FROM procesamiento.sin_senal_viaje WHERE viaje_id = $1`, viaje).Scan(&tipo, &us))
	return tipo, us
}

// Con el canal caído una condición ya detectada no suma unidades sin evento (DEC-170
// #14c): unid2 cruza el plazo durante la caída y no entra al conjunto, así el
// `recuperado` posterior no lista una unidad que nunca tuvo `detectado`. Falla
// si decidirDetectado vuelve a ampliar el conjunto con el canal caído.
func TestCanalCaidoNoAmpliaLaCondicionAbierta(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1, unid2)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	enMarcha(t, e, unid2, ahoraPrueba.Add(-80*time.Second)) // aún dentro de 90 s
	s := sondeoEn(ahoraPrueba)
	d := detectorConSondeo(t, e, ahoraPrueba, s)
	canal := &canalFijoInt{}
	d.Canal = canal
	requiere(t, d.Evaluar(e.ctx))
	if _, us := unidadesSinSenal(t, e, viajeA); !slices.Equal(us, []string{unid1}) {
		t.Fatalf("precondición: %v", us)
	}

	canal.e = procesamiento.EstadoCanal{Caido: true, Desde: ahoraPrueba}
	s.Marcar(ahoraPrueba.Add(30 * time.Second)) // unid2 llega a 110 s
	requiere(t, d.Evaluar(e.ctx))
	if _, us := unidadesSinSenal(t, e, viajeA); !slices.Equal(us, []string{unid1}) {
		t.Fatalf("con el canal caído el conjunto no cambia: %v", us)
	}
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado"}) {
		t.Fatalf("sin eventos nuevos: %v", got)
	}

	canal.e = procesamiento.EstadoCanal{}
	requiere(t, d.Evaluar(e.ctx)) // sano: la regla de siempre amplía y no publica
	if _, us := unidadesSinSenal(t, e, viajeA); !slices.Equal(us, []string{unid1, unid2}) {
		t.Fatalf("al volver el canal rige la regla de siempre: %v", us)
	}
}

// Tras un `recuperado` (prev no detectado) el canal caído tampoco permite reabrir.
// Falla si la supresión solo cubre «sin estado previo».
func TestCanalCaidoNoReabreTrasRecuperado(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	s := sondeoEn(ahoraPrueba)
	d := detectorConSondeo(t, e, ahoraPrueba, s)
	canal := &canalFijoInt{}
	d.Canal = canal
	requiere(t, d.Evaluar(e.ctx)) // detectado
	enMarcha(t, e, unid1, ahoraPrueba.Add(-10*time.Second))
	requiere(t, d.Evaluar(e.ctx)) // recuperado
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado", "sin_senal.recuperado"}) {
		t.Fatalf("precondición: %v", got)
	}
	canal.e = procesamiento.EstadoCanal{Caido: true, Desde: ahoraPrueba}
	s.Marcar(ahoraPrueba.Add(5 * time.Minute)) // unid1 vuelve a quedar vencida
	requiere(t, d.Evaluar(e.ctx))
	if got := tipos(salidas(t, e)); len(got) != 2 {
		t.Fatalf("con el canal caído no se reabre: %v", got)
	}
}

// Con el canal caído una condición detectada SÍ se cierra si la unidad reporta
// (DEC-170 #3). Falla si la rama de cierre también se congela con el canal caído.
func TestCanalCaidoCierraLaCondicionSiLaUnidadReporta(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	s := sondeoEn(ahoraPrueba)
	d := detectorConSondeo(t, e, ahoraPrueba, s)
	canal := &canalFijoInt{}
	d.Canal = canal
	requiere(t, d.Evaluar(e.ctx))
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado"}) {
		t.Fatalf("precondición: %v", got)
	}
	canal.e = procesamiento.EstadoCanal{Caido: true, Desde: ahoraPrueba}
	enMarcha(t, e, unid1, ahoraPrueba.Add(-10*time.Second)) // la unidad reporta
	requiere(t, d.Evaluar(e.ctx))
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado", "sin_senal.recuperado"}) {
		t.Fatalf("con el canal caído la condición se cierra si la unidad reporta: %v", got)
	}
}
