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

// detectorConCanal arma un detector cuyo sondeo y canal son el mismo SondeoExitoso
// (marcado en el reloj) y con N segundos de silencio (0 = segunda señal apagada).
func detectorConCanal(t *testing.T, e *entorno, r *relojMutable, s *procesamiento.SondeoExitoso, n time.Duration) *procesamiento.Detector {
	t.Helper()
	pool := &platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol}
	d, err := procesamiento.NuevoDetector(pool, proyeccion(e), e.store, r, s, 0, nil)
	requiere(t, err)
	c, err := procesamiento.NuevoCanal(s, proyeccion(e), e.store, r, n, nil)
	requiere(t, err)
	d.Canal = c
	return d
}

func sondeoEn(t time.Time) *procesamiento.SondeoExitoso {
	s := &procesamiento.SondeoExitoso{}
	s.Marcar(t)
	return s
}

// Con el canal caído por la segunda señal (dos unidades en marcha, ninguna
// reportó en N s) el detector no abre SIN_SENAL, y con N = 0 o con una sola
// unidad en marcha sí abre. Falla si se quita la supresión del detector, si la
// señal cuenta con una sola unidad o si N = 0 no la apaga.
func TestCanalSegundaSenalSuprimeLaApertura(t *testing.T) {
	r := &relojMutable{t: ahoraPrueba}
	casos := []struct {
		nombre string
		n      time.Duration
		unid2  func(*testing.T, *entorno) // muestra de la segunda unidad
		abre   bool
	}{
		{"dos en marcha sin reporte, N = 60 s: no abre", 60 * time.Second, func(t *testing.T, e *entorno) { enMarcha(t, e, unid2, ahoraPrueba.Add(-120*time.Second)) }, false},
		{"N = 0: la segunda señal está apagada y abre", 0, func(t *testing.T, e *entorno) { enMarcha(t, e, unid2, ahoraPrueba.Add(-120*time.Second)) }, true},
		{"una sola en marcha: no hay segunda señal y abre", 60 * time.Second, func(t *testing.T, e *entorno) {
			cero := 0.0
			muestraEn(t, e, unid2, ahoraPrueba.Add(-10*time.Second), &cero, "on")
		}, true},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			e := preparar(t)
			enTransito(t, e, viajeA, unid1, unid2)
			enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
			c.unid2(t, e)
			requiere(t, detectorConCanal(t, e, r, sondeoEn(ahoraPrueba), c.n).Evaluar(e.ctx))
			got := tipos(salidas(t, e))
			if c.abre && !slices.Equal(got, []string{"sin_senal.detectado"}) {
				t.Fatalf("debía abrir: %v", got)
			}
			if !c.abre && len(got) != 0 {
				t.Fatalf("con el canal caído no debía abrir: %v", got)
			}
		})
	}
}

// El error del último ciclo también suprime la apertura aunque el sondeo previo
// sea reciente, y al volver el canal (ciclo exitoso) la condición se abre.
func TestCanalCicloFallidoSuprimeYAlVolverAbre(t *testing.T) {
	e := preparar(t)
	r := &relojMutable{t: ahoraPrueba}
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	s := sondeoEn(ahoraPrueba)
	s.MarcarFallo()
	d := detectorConCanal(t, e, r, s, 0)
	requiere(t, d.Evaluar(e.ctx))
	if got := salidas(t, e); len(got) != 0 {
		t.Fatalf("con el último ciclo en error no se abre: %v", tipos(got))
	}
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

// El estado con la base real: `desde` estable y la segunda señal leen
// unidad_viaje y la posición vigente de verdad.
func TestCanalEstadoConBaseReal(t *testing.T) {
	e := preparar(t)
	r := &relojMutable{t: ahoraPrueba}
	enTransito(t, e, viajeA, unid1, unid2)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-5*time.Minute))
	enMarcha(t, e, unid2, ahoraPrueba.Add(-5*time.Minute))
	s := sondeoEn(ahoraPrueba)
	c, err := procesamiento.NuevoCanal(s, proyeccion(e), e.store, r, 60*time.Second, nil)
	requiere(t, err)
	e1, err := c.Estado(e.ctx)
	requiere(t, err)
	if !e1.Caido {
		t.Fatal("dos en marcha sin reporte: caído")
	}
	r.t = ahoraPrueba.Add(20 * time.Second)
	e2, err := c.Estado(e.ctx)
	requiere(t, err)
	if !e2.Caido || !e2.Desde.Equal(e1.Desde) {
		t.Fatalf("desde estable: %+v vs %+v", e2, e1)
	}
	enMarcha(t, e, unid1, r.t)
	// El helper no actualiza received_at en el upsert: lo fijamos como lo haría una muestra nueva.
	_, err = e.pool.Exec(e.ctx, `UPDATE procesamiento.posicion_actual SET received_at = $2 WHERE unidad_id = $1`, unid1, r.t)
	requiere(t, err)
	e3, err := c.Estado(e.ctx)
	requiere(t, err)
	if e3.Caido {
		t.Fatalf("una unidad en marcha reportó: normal, %+v", e3)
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
