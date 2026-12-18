package procesamiento

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
)

// countingViajes cuenta las lecturas de Viaje (una por llenado de la caché). Con
// gate, cada lectura espera a que se cierre, respetando su ctx.
type countingViajes struct {
	viajesFalso
	reads atomic.Int64
	gate  chan struct{}
}

func (c *countingViajes) Viaje(ctx context.Context, id string) (UnidadViaje, error) {
	c.reads.Add(1)
	if c.gate != nil {
		select {
		case <-c.gate:
		case <-ctx.Done():
			return UnidadViaje{}, ctx.Err()
		}
	}
	return c.viajesFalso.Viaje(ctx, id)
}

// viajeConPosicion: viaje A en curso con unidad1, que tiene posición con dirección.
func viajeConPosicion() (*countingViajes, posicionesFalso) {
	v := &countingViajes{viajesFalso: viajesFalso{
		viajes:  map[string]UnidadViaje{viajeA: enCursoA(unidad1), viajeB: {ViajeID: viajeB, Estado: "EN_TRANSITO"}},
		enCurso: map[string]UnidadViaje{unidad1: enCursoA(unidad1)},
	}}
	p := posicion(10.5, nil, nil)
	p.Direccion = strptr("Calle Sintetica 1")
	return v, posicionesFalso{unidad1: p}
}

func listarOK(t *testing.T, l *Lectura, id string) int {
	t.Helper()
	res, err := l.Listar(context.Background(), uuid.MustParse(id))
	if err != nil {
		t.Fatalf("Listar: %v", err)
	}
	return len(res.Posiciones)
}

func expectReads(t *testing.T, v *countingViajes, want int64) {
	t.Helper()
	if got := v.reads.Load(); got != want {
		t.Fatalf("lecturas a la base = %d, se esperaban %d", got, want)
	}
}

// Dentro de la misma versión, N peticiones del mismo viaje dan una lectura.
func TestListarSameVersionReadsOnce(t *testing.T) {
	v, p := viajeConPosicion()
	l := nuevaLectura(v, p, new(atomic.Uint64), nil)
	for range 5 {
		if n := listarOK(t, l, viajeA); n != 1 {
			t.Fatalf("posiciones = %d, se esperaba 1", n)
		}
	}
	expectReads(t, v, 1)
}

// N peticiones simultáneas del mismo viaje comparten UNA lectura (singleflight).
func TestListarConcurrentRequestsShareOneRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, p := viajeConPosicion()
		v.gate = make(chan struct{})
		l := nuevaLectura(v, p, new(atomic.Uint64), nil)
		const n = 10
		errs := make(chan error, n)
		for range n {
			go func() {
				_, err := l.Listar(context.Background(), uuid.MustParse(viajeA))
				errs <- err
			}()
		}
		synctest.Wait() // las n esperan la misma lectura, detenida en gate
		expectReads(t, v, 1)
		close(v.gate)
		for range n {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		expectReads(t, v, 1)
	})
}

// Al subir la versión (ciclo de polling o evento) se relee la base.
func TestListarRereadsWhenVersionRises(t *testing.T) {
	v, p := viajeConPosicion()
	version := new(atomic.Uint64)
	l := nuevaLectura(v, p, version, nil)
	listarOK(t, l, viajeA)
	version.Add(1)
	listarOK(t, l, viajeA)
	listarOK(t, l, viajeA)
	expectReads(t, v, 2)
}

// Sin cambio de versión, vencido el tope técnico se relee.
func TestListarRereadsAfterMaxAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, p := viajeConPosicion()
		l := nuevaLectura(v, p, new(atomic.Uint64), nil)
		listarOK(t, l, viajeA)
		time.Sleep(cacheMaxAge - time.Millisecond)
		listarOK(t, l, viajeA)
		expectReads(t, v, 1)
		time.Sleep(time.Millisecond)
		listarOK(t, l, viajeA)
		expectReads(t, v, 2)
	})
}

// La petición que inicia la lectura se cancela; la que esperaba el mismo viaje
// recibe el resultado. Falla si la lectura usa el ctx de quien la inició.
func TestListarCancelDoesNotSpreadToOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, p := viajeConPosicion()
		v.gate = make(chan struct{})
		l := nuevaLectura(v, p, new(atomic.Uint64), nil)
		id := uuid.MustParse(viajeA)

		ctxA, cancelA := context.WithCancel(context.Background())
		errA := make(chan error, 1)
		go func() { _, err := l.Listar(ctxA, id); errA <- err }()
		synctest.Wait() // A inició la lectura y quedó detenida en gate

		type result struct {
			n   int
			err error
		}
		resB := make(chan result, 1)
		go func() {
			res, err := l.Listar(context.Background(), id)
			resB <- result{len(res.Posiciones), err}
		}()
		synctest.Wait() // B espera la misma lectura

		cancelA()
		if err := <-errA; !errors.Is(err, context.Canceled) {
			t.Fatalf("A debía terminar por su cancelación: %v", err)
		}
		close(v.gate)
		if r := <-resB; r.err != nil || r.n != 1 {
			t.Fatalf("B no debía heredar la cancelación de A: %+v", r)
		}
		expectReads(t, v, 1)
	})
}

// Una petición que llega después de subir la versión no se une a la lectura que
// empezó antes del cambio: lee de nuevo. Falla si la versión no va en la llave.
func TestListarAfterVersionRiseDoesNotJoinOlderRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, p := viajeConPosicion()
		v.gate = make(chan struct{})
		version := new(atomic.Uint64)
		l := nuevaLectura(v, p, version, nil)
		errs := make(chan error, 2)
		listar := func() { _, err := l.Listar(context.Background(), uuid.MustParse(viajeA)); errs <- err }
		go listar()
		synctest.Wait() // la lectura de la versión 0 quedó detenida en gate
		version.Add(1)
		go listar()
		synctest.Wait()
		expectReads(t, v, 2)
		close(v.gate)
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
	})
}

// Un error no se guarda: la siguiente petición vuelve a leer.
func TestListarDoesNotCacheErrors(t *testing.T) {
	v, p := viajeConPosicion()
	l := nuevaLectura(v, p, new(atomic.Uint64), nil)
	v.err = errors.New("pgx: conexión caída")
	for range 2 {
		if _, err := l.Listar(context.Background(), uuid.MustParse(viajeA)); err == nil {
			t.Fatal("se esperaba el error de la base")
		}
	}
	expectReads(t, v, 2)
	v.err = nil
	listarOK(t, l, viajeA)
	listarOK(t, l, viajeA)
	expectReads(t, v, 3)
}

// La audiencia Cliente nunca lee la caché Interna: la entrada trae la dirección y
// se salta la cota entre clientes. Falla si ListarDeCliente sale de la caché.
func TestListarDeClienteBypassesCache(t *testing.T) {
	v, p := viajeConPosicion()
	l := nuevaLectura(v, p, new(atomic.Uint64), nil)
	id := uuid.MustParse(viajeA)
	interna, err := l.Listar(context.Background(), id)
	if err != nil || len(interna.Posiciones) != 1 || interna.Posiciones[0].Direccion == nil {
		t.Fatalf("Interna con dirección: %+v, %v", interna.Posiciones, err)
	}
	for i := range 2 {
		res, err := l.ListarDeCliente(context.Background(), id, clienteA)
		if err != nil || len(res.Posiciones) != 1 || res.Posiciones[0].Direccion != nil {
			t.Fatalf("Cliente sin dirección: %+v, %v", res.Posiciones, err)
		}
		expectReads(t, v, int64(2+i))
	}
}

// Las entradas de una versión vieja o pasadas del tope se desalojan al llenar
// otra: el mapa no crece con cada viaje pedido.
func TestViajeCacheEvictsStaleEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, p := viajeConPosicion()
		version := new(atomic.Uint64)
		l := nuevaLectura(v, p, version, nil)
		listarOK(t, l, viajeA)
		version.Add(1)
		listarOK(t, l, viajeB)
		if _, ok := l.cache.entries[uuid.MustParse(viajeA)]; ok || len(l.cache.entries) != 1 {
			t.Fatalf("con la versión nueva solo debía quedar B: %v", l.cache.entries)
		}
		time.Sleep(cacheMaxAge)
		listarOK(t, l, viajeA)
		if _, ok := l.cache.entries[uuid.MustParse(viajeB)]; ok || len(l.cache.entries) != 1 {
			t.Fatalf("vencido el tope solo debía quedar A: %v", l.cache.entries)
		}
	})
}

// El canal sigue reflejando el estado global en cada petición aunque «afectado»
// salga de la caché.
func TestCanalGlobalStateWithCachedAfectado(t *testing.T) {
	v := &countingViajes{viajesFalso: viajesFalso{
		viajes:  map[string]UnidadViaje{viajeA: enCursoA(unidad1)},
		enCurso: map[string]UnidadViaje{unidad1: enCursoA(unidad1)},
	}}
	fuente := &canalFijo{}
	version := new(atomic.Uint64)
	mux := http.NewServeMux()
	nuevaLecturaCanal(v, gpsFalso{unidad1: true}, fuente, version, nil).Routes(mux, autenticadorFalso{})

	if w := pedirCanal(mux, viajeA, tokenOK); w.Code != 200 || !strings.Contains(w.Body.String(), `"estado":"normal"`) {
		t.Fatalf("normal: %d %s", w.Code, w.Body)
	}
	fuente.e = EstadoCanal{Caido: true, Desde: t0}
	if w := pedirCanal(mux, viajeA, tokenOK); w.Code != 200 || !strings.Contains(w.Body.String(), `"estado":"caido"`) {
		t.Fatalf("caído: %d %s", w.Code, w.Body)
	}
	fuente.e = EstadoCanal{SinCiclo: true}
	if w := pedirCanal(mux, viajeA, tokenOK); w.Code != 204 {
		t.Fatalf("sin ciclo: %d %s", w.Code, w.Body)
	}
	expectReads(t, v, 1)
	version.Add(1)
	pedirCanal(mux, viajeA, tokenOK)
	expectReads(t, v, 2)
}

// Un cambio que confirma DURANTE una lectura deja esa lectura vieja: no debe servir
// a la versión nueva. Falla si la entrada se marca con la versión leída después.
func TestListarLecturaSolapadaConUnCambioNoSeConserva(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, p := viajeConPosicion()
		v.gate = make(chan struct{})
		version := new(atomic.Uint64)
		l := nuevaLectura(v, p, version, nil)
		done := make(chan struct{})
		go func() { listarOK(t, l, viajeA); close(done) }()
		synctest.Wait() // lectura en curso con la versión 0
		version.Add(1)  // un cambio confirma durante la lectura
		close(v.gate)
		<-done
		v.gate = nil
		listarOK(t, l, viajeA)
		expectReads(t, v, 2) // la lectura solapada no sirve a la versión 1
	})
}

// Quien se une tarde a un llenado que vence por su fillTimeout todavía tiene
// presupuesto: debe leer de nuevo y responder, no heredar el plazo vencido (500).
func TestLlenadoVencidoReintentaSiQuedaPresupuesto(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newViajeCache[int](new(atomic.Uint64))
		var lecturas atomic.Int32
		read := func(ctx context.Context) (int, error) {
			if lecturas.Add(1) == 1 {
				<-ctx.Done() // la primera lectura se cuelga hasta su plazo
				return 0, ctx.Err()
			}
			return 7, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		got, err := c.get(ctx, uuid.New(), read)
		if err != nil || got != 7 {
			t.Fatalf("get = %d, %v; se esperaba 7 tras releer", got, err)
		}
		if n := lecturas.Load(); n != 2 {
			t.Fatalf("lecturas = %d; se esperaban 2", n)
		}
	})
}

// Un pánico en la lectura sale como error de la petición; no debe tumbar el proceso.
func TestPanicoEnElLlenadoSaleComoError(t *testing.T) {
	c := newViajeCache[int](new(atomic.Uint64))
	_, err := c.get(context.Background(), uuid.New(), func(context.Context) (int, error) { panic("lectura rota") })
	if err == nil || !strings.Contains(err.Error(), "lectura rota") {
		t.Fatalf("err = %v; se esperaba el pánico como error", err)
	}
}

// Cada espera queda entre 0 y min(3 s, 50 ms·2^n), y varía (jitter).
func TestBackoffConTechoYJitter(t *testing.T) {
	for n := range fillAttempts - 1 {
		techo := min(fillBackoffMax, fillBackoffBase<<n)
		vistos := map[time.Duration]bool{}
		for range 200 {
			d := backoff(n)
			if d < 0 || d > techo {
				t.Fatalf("backoff(%d) = %v; fuera de [0, %v]", n, d, techo)
			}
			vistos[d] = true
		}
		if len(vistos) < 2 {
			t.Fatalf("backoff(%d) no varía: %v", n, vistos)
		}
	}
	if techo := min(fillBackoffMax, fillBackoffBase<<(fillAttempts-2)); techo != 3*time.Second {
		t.Fatalf("el techo de la última espera es %v; se esperaba 3 s", techo)
	}
	for _, n := range []int{16, 40, 100} { // sin desbordar aunque crezcan los intentos
		if d := backoff(n); d < 0 || d > fillBackoffMax {
			t.Fatalf("backoff(%d) = %v; fuera de [0, 3 s]", n, d)
		}
	}
}

// Si todos los llenados vencen, se rinde tras 15 intentos con el plazo vencido.
func TestLlenadoVencidoSeRindeTras15Intentos(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newViajeCache[int](new(atomic.Uint64))
		var lecturas atomic.Int32
		read := func(ctx context.Context) (int, error) {
			lecturas.Add(1)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		_, err := c.get(context.Background(), uuid.New(), read)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v; se esperaba DeadlineExceeded", err)
		}
		if n := lecturas.Load(); n != fillAttempts {
			t.Fatalf("lecturas = %d; se esperaban %d", n, fillAttempts)
		}
	})
}

// El ctx de la petición corta los reintentos, también a mitad de una espera, y
// responde con su propio error (para que salga como cancelación, no como 500).
func TestReintentoCortadoPorElCtx(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newViajeCache[int](new(atomic.Uint64))
		c.backoff = func(int) time.Duration { return time.Second }
		var lecturas atomic.Int32
		read := func(ctx context.Context) (int, error) {
			lecturas.Add(1)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		corte := fillTimeout + 500*time.Millisecond // a mitad de la primera espera de 1 s
		time.AfterFunc(corte, cancel)
		inicio := time.Now()
		_, err := c.get(ctx, uuid.New(), read)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v; se esperaba Canceled del ctx de la petición", err)
		}
		if transcurrido := time.Since(inicio); transcurrido != corte {
			t.Fatalf("get volvió a los %v; debía volver al cancelar, a los %v", transcurrido, corte)
		}
		if n := lecturas.Load(); n != 1 {
			t.Fatalf("lecturas = %d; el ctx debía cortar antes del segundo intento", n)
		}
	})
}

// El reintento recalcula la versión: si un cambio confirmó durante el intento
// vencido, la entrada nueva queda con la versión actual y sirve a la siguiente
// petición sin releer.
func TestReintentoRecalculaLaVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		version := new(atomic.Uint64)
		c := newViajeCache[int](version)
		id := uuid.New()
		var lecturas atomic.Int32
		read := func(ctx context.Context) (int, error) {
			if lecturas.Add(1) == 1 {
				<-ctx.Done() // el primer intento vence
				return 0, ctx.Err()
			}
			return 7, nil
		}
		done := make(chan struct{})
		go func() {
			if _, err := c.get(context.Background(), id, read); err != nil {
				t.Errorf("get: %v", err)
			}
			close(done)
		}()
		synctest.Wait() // primer intento en curso con la versión 0
		version.Add(1)  // un cambio confirma mientras tanto
		<-done
		if got, err := c.get(context.Background(), id, read); err != nil || got != 7 {
			t.Fatalf("get = %d, %v", got, err)
		}
		if n := lecturas.Load(); n != 2 {
			t.Fatalf("lecturas = %d; se esperaban 2 (el reintento debió llenar con la versión 1)", n)
		}
	})
}
