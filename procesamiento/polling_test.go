package procesamiento

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

type fuenteFalsa struct {
	pos []ingest.PosicionNormalizada
	om  ingest.Omitidas
	err error
}

func (f fuenteFalsa) Posiciones(context.Context) ([]ingest.PosicionNormalizada, ingest.Omitidas, error) {
	return f.pos, f.om, f.err
}

// registradorFalso devuelve un resultado por posición según su VehicleID.
type registradorFalso struct {
	res map[string]Resultado
	err map[string]error
}

func (f registradorFalso) Registrar(_ context.Context, n ingest.PosicionNormalizada) (Resultado, error) {
	return f.res[n.VehicleID], f.err[n.VehicleID]
}

type relojMutable struct {
	mu sync.Mutex
	t  time.Time
}

func (r *relojMutable) Ahora() time.Time { r.mu.Lock(); defer r.mu.Unlock(); return r.t }
func (r *relojMutable) avanzar(d time.Duration) {
	r.mu.Lock()
	r.t = r.t.Add(d)
	r.mu.Unlock()
}

var inicioFijo = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

func TestPollingCicloCuenta(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	pos := []ingest.PosicionNormalizada{{VehicleID: "a", Lat: 19.123456}, {VehicleID: "b", VIN: "VIN-X"}, {VehicleID: "c"}, {VehicleID: "d"}}
	p, err := NuevoPolling(fuenteFalsa{pos: pos}, registradorFalso{
		res: map[string]Resultado{"a": {Duplicada: true}, "b": {NoAtribuida: true}, "c": {SinViaje: true}},
		err: map[string]error{"d": errors.New("falla")},
	}, time.Second, &relojMutable{t: inicioFijo}, new(atomic.Uint64), log)
	if err != nil {
		t.Fatal(err)
	}
	got := p.ciclo(context.Background())
	if want := (ResumenCiclo{Recibidas: 4, Duplicadas: 1, NoAtribuidas: 1, SinViaje: 1, Errores: 1}); got != want {
		t.Fatalf("resumen %+v, quería %+v", got, want)
	}
	salida := buf.String()
	if !strings.Contains(salida, `"recibidas":4`) || strings.Contains(salida, "19.12") || strings.Contains(salida, "VIN-X") {
		t.Fatalf("log incorrecto o con datos sensibles: %s", salida)
	}
}

func TestPollingFalloDeFuenteNoPanica(t *testing.T) {
	p, _ := NuevoPolling(fuenteFalsa{err: errors.New("caído")}, registradorFalso{}, time.Second, &relojMutable{t: inicioFijo}, new(atomic.Uint64), slog.New(slog.DiscardHandler))
	if got := p.ciclo(context.Background()); got.Errores != 1 || got.Recibidas != 0 {
		t.Fatalf("resumen %+v", got)
	}
}

func TestPollingRunCadenciaYDrenado(t *testing.T) {
	reloj := &relojMutable{t: inicioFijo}
	p, _ := NuevoPolling(fuenteFalsa{}, registradorFalso{}, 30*time.Second, reloj, new(atomic.Uint64), slog.New(slog.DiscardHandler))

	ctx, cancel := context.WithCancel(context.Background())
	var esperas []time.Duration
	p.Esperar = func(ctx context.Context, d time.Duration) error {
		esperas = append(esperas, d)
		reloj.avanzar(d)
		if len(esperas) == 3 {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run debe devolver nil al drenar: %v", err)
	}
	if len(esperas) != 3 || esperas[0] != 30*time.Second {
		t.Fatalf("esperas %v", esperas)
	}
	if p.Ready(context.Background()) == nil {
		t.Fatal("tras drenar el worker ya no está listo")
	}
}

// registrarFunc adapta una función al puerto RegistradorAtribuido.
type registrarFunc func(context.Context, ingest.PosicionNormalizada) (Resultado, error)

func (f registrarFunc) Registrar(ctx context.Context, n ingest.PosicionNormalizada) (Resultado, error) {
	return f(ctx, n)
}

// La versión de datos sube una vez por ciclo, después de registrar y de barrer
// (DEC-176 #1). Falla si sube antes: la caché guardaría datos previos al ciclo
// con la versión nueva.
func TestPollingRaisesVersionAfterEachCycle(t *testing.T) {
	version := new(atomic.Uint64)
	var vistas []uint64
	anotar := func() { vistas = append(vistas, version.Load()) }
	p, err := NuevoPolling(fuenteFalsa{pos: []ingest.PosicionNormalizada{{VehicleID: "a"}}},
		registrarFunc(func(context.Context, ingest.PosicionNormalizada) (Resultado, error) {
			anotar()
			return Resultado{}, nil
		}),
		time.Second, &relojMutable{t: inicioFijo}, version, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	p.Barrido = func(context.Context) (int64, error) { anotar(); return 0, nil }
	ctx, cancel := context.WithCancel(context.Background())
	ciclos := 0
	p.Esperar = func(ctx context.Context, _ time.Duration) error {
		if ciclos++; ciclos == 2 {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	if err := p.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(vistas); got != "[0 0 1 1]" || version.Load() != 2 {
		t.Fatalf("versión vista al registrar y barrer = %s, final %d; se esperaba [0 0 1 1] y 2", got, version.Load())
	}
}

func TestPollingReady(t *testing.T) {
	reloj := &relojMutable{t: inicioFijo}
	p, _ := NuevoPolling(fuenteFalsa{}, registradorFalso{}, 30*time.Second, reloj, new(atomic.Uint64), slog.New(slog.DiscardHandler))
	if p.Ready(context.Background()) == nil {
		t.Fatal("antes de Run no debe estar listo")
	}
	p.corriendo.Store(true)
	p.marcar()
	if err := p.Ready(context.Background()); err != nil {
		t.Fatalf("recién marcado debe estar listo: %v", err)
	}
	reloj.avanzar(3*30*time.Second + holguraReady + time.Second)
	if p.Ready(context.Background()) == nil {
		t.Fatal("sin ciclos recientes debe dejar de estar listo")
	}
}

func TestNuevoPollingValida(t *testing.T) {
	r := &relojMutable{t: inicioFijo}
	if _, err := NuevoPolling(fuenteFalsa{}, registradorFalso{}, 0, r, new(atomic.Uint64), nil); err == nil {
		t.Error("intervalo 0 debía fallar")
	}
	if _, err := NuevoPolling(nil, registradorFalso{}, time.Second, r, new(atomic.Uint64), nil); err == nil {
		t.Error("fuente nil debía fallar")
	}
	if _, err := NuevoPolling(fuenteFalsa{}, registradorFalso{}, time.Second, r, nil, nil); err == nil {
		t.Error("versión nil debía fallar")
	}
}

func TestPollingErroresConsecutivosEnLog(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	p, _ := NuevoPolling(fuenteFalsa{err: errors.New("respuesta HTTP 401")}, registradorFalso{}, time.Second, &relojMutable{t: inicioFijo}, new(atomic.Uint64), log)
	p.ciclo(context.Background())
	p.ciclo(context.Background())
	if !strings.Contains(buf.String(), `"ciclos_error_consecutivos":2`) {
		t.Fatalf("falta el conteo de ciclos con error consecutivos: %s", buf.String())
	}
	// Un ciclo sano reinicia el conteo y el resumen lo lleva en el log.
	p.fuente = fuenteFalsa{om: ingest.Omitidas{SinUbicacion: 1, CoordenadasInvalidas: 1}}
	buf.Reset()
	got := p.ciclo(context.Background())
	if got.Omitidas.Total() != 2 || !strings.Contains(buf.String(), `"ciclos_error_consecutivos":0`) ||
		!strings.Contains(buf.String(), `"omitidas":2`) {
		t.Fatalf("resumen %+v log %s", got, buf.String())
	}
}

// El barrido corre una vez por ciclo (aun si la consulta al proveedor falla) y su
// error no detiene el polling.
func TestPollingBarridoAlFinalDeCadaCiclo(t *testing.T) {
	var buf bytes.Buffer
	reloj := &relojMutable{t: inicioFijo}
	p, _ := NuevoPolling(fuenteFalsa{err: errors.New("proveedor caído")}, registradorFalso{}, 30*time.Second, reloj, new(atomic.Uint64), slog.New(slog.NewJSONHandler(&buf, nil)))
	llamadas := 0
	p.Barrido = func(context.Context) (int64, error) {
		llamadas++
		if llamadas == 2 {
			return 0, errors.New("base caída")
		}
		return 3, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	esperas := 0
	p.Esperar = func(ctx context.Context, d time.Duration) error {
		if esperas++; esperas == 3 {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	if err := p.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if llamadas != 3 {
		t.Fatalf("barridos = %d, quería 3 (uno por ciclo)", llamadas)
	}
	if s := buf.String(); !strings.Contains(s, "base caída") || !strings.Contains(s, `"completadas":3`) {
		t.Fatalf("el log no refleja el barrido: %s", s)
	}
}

// El instante del último sondeo avanza solo con un ciclo sin error (consulta y
// registro): un ciclo fallido (consulta o registro) lo deja donde estaba. Tras
// arrancar no hay instante (el detector de sin señal no evalúa).
func TestPollingMarcaElSondeoSoloSiElCicloEsExitoso(t *testing.T) {
	reloj := &relojMutable{t: inicioFijo}
	s := &SondeoExitoso{}
	nuevo := func(f fuenteFalsa, r registradorFalso) *Polling {
		p, _ := NuevoPolling(f, r, time.Second, reloj, new(atomic.Uint64), slog.New(slog.DiscardHandler))
		p.Sondeo = s
		return p
	}
	if _, ok := s.Ultimo(); ok {
		t.Fatal("al arrancar no debe haber sondeo")
	}
	nuevo(fuenteFalsa{}, registradorFalso{}).ciclo(context.Background())
	if got, ok := s.Ultimo(); !ok || !got.Equal(inicioFijo) {
		t.Fatalf("ciclo exitoso: %v %v", got, ok)
	}

	reloj.avanzar(time.Minute)
	nuevo(fuenteFalsa{err: errors.New("caído")}, registradorFalso{}).ciclo(context.Background())
	nuevo(fuenteFalsa{pos: []ingest.PosicionNormalizada{{VehicleID: "d"}}}, registradorFalso{err: map[string]error{"d": errors.New("falla")}}).ciclo(context.Background())
	if got, _ := s.Ultimo(); !got.Equal(inicioFijo) {
		t.Fatalf("un ciclo fallido no debe avanzar el sondeo: %v", got)
	}

	nuevo(fuenteFalsa{}, registradorFalso{}).ciclo(context.Background())
	if got, _ := s.Ultimo(); !got.Equal(inicioFijo.Add(time.Minute)) {
		t.Fatalf("el siguiente ciclo exitoso avanza: %v", got)
	}
}

// fuenteQueTarda avanza el reloj durante la consulta: el ciclo dura d.
type fuenteQueTarda struct {
	reloj *relojMutable
	d     time.Duration
	fuenteFalsa
}

func (f fuenteQueTarda) Posiciones(ctx context.Context) ([]ingest.PosicionNormalizada, ingest.Omitidas, error) {
	f.reloj.avanzar(f.d)
	return f.fuenteFalsa.Posiciones(ctx)
}

// El sondeo se marca con el INICIO del ciclo, no con su fin (falla si se marca
// con p.reloj.Ahora() al terminar): lo leído es posterior al inicio.
func TestPollingMarcaElInicioDelCicloNoElFin(t *testing.T) {
	reloj := &relojMutable{t: inicioFijo}
	s := &SondeoExitoso{}
	p, _ := NuevoPolling(fuenteQueTarda{reloj: reloj, d: 20 * time.Second}, registradorFalso{}, time.Second, reloj, new(atomic.Uint64), slog.New(slog.DiscardHandler))
	p.Sondeo = s
	p.ciclo(context.Background())
	if got, ok := s.Ultimo(); !ok || !got.Equal(inicioFijo) {
		t.Fatalf("sondeo %v (ok=%v), quería el inicio %v", got, ok, inicioFijo)
	}
}

// Una paginación incompleta registra lo leído pero no marca el sondeo.
func TestPollingPaginacionIncompletaRegistraYNoMarca(t *testing.T) {
	s := &SondeoExitoso{}
	f := fuenteFalsa{pos: []ingest.PosicionNormalizada{{VehicleID: "a"}, {VehicleID: "b"}}, err: ingest.ErrPaginacionIncompleta}
	p, _ := NuevoPolling(f, registradorFalso{}, time.Second, &relojMutable{t: inicioFijo}, new(atomic.Uint64), slog.New(slog.DiscardHandler))
	p.Sondeo = s
	got := p.ciclo(context.Background())
	if got.Recibidas != 2 || got.Errores != 1 {
		t.Fatalf("resumen %+v: debía registrar lo leído y contar un error", got)
	}
	if _, ok := s.Ultimo(); ok {
		t.Fatal("con la flota incompleta el sondeo no debe marcarse")
	}
}

// Fallido sigue SOLO a la última consulta a Motive (error HTTP o paginación
// incompleta, DEC-170 #18). Una posición que no se registra no lo marca, ni
// lo deja puesto tras una consulta buena; un apagado a medio ciclo tampoco cuenta.
func TestPollingMarcaElFalloDelCanal(t *testing.T) {
	s := &SondeoExitoso{}
	nuevo := func(f fuenteFalsa, r registradorFalso) *Polling {
		p, _ := NuevoPolling(f, r, time.Second, &relojMutable{t: inicioFijo}, new(atomic.Uint64), slog.New(slog.DiscardHandler))
		p.Sondeo = s
		return p
	}
	ctx := context.Background()
	casos := []struct {
		nombre string
		f      fuenteFalsa
		r      registradorFalso
		fallo  bool
	}{
		{"exitoso", fuenteFalsa{}, registradorFalso{}, false},
		{"consulta caída", fuenteFalsa{err: errors.New("caído")}, registradorFalso{}, true},
		{"exitoso de nuevo", fuenteFalsa{}, registradorFalso{}, false},
		{"paginación incompleta", fuenteFalsa{pos: []ingest.PosicionNormalizada{{VehicleID: "a"}}, err: ingest.ErrPaginacionIncompleta}, registradorFalso{}, true},
		{"posición sin registrar", fuenteFalsa{pos: []ingest.PosicionNormalizada{{VehicleID: "d"}}}, registradorFalso{err: map[string]error{"d": errors.New("falla")}}, false},
		{"consulta caída otra vez", fuenteFalsa{err: errors.New("caído")}, registradorFalso{}, true},
		{"consulta buena con posición sin registrar limpia el fallo", fuenteFalsa{pos: []ingest.PosicionNormalizada{{VehicleID: "d"}}}, registradorFalso{err: map[string]error{"d": errors.New("falla")}}, false},
		{"exitoso al final", fuenteFalsa{}, registradorFalso{}, false},
	}
	for _, c := range casos {
		nuevo(c.f, c.r).ciclo(ctx)
		if s.Fallido() != c.fallo {
			t.Fatalf("%s: Fallido = %v, quería %v", c.nombre, s.Fallido(), c.fallo)
		}
	}
	cancelado, cancelar := context.WithCancel(ctx)
	cancelar()
	nuevo(fuenteFalsa{err: context.Canceled}, registradorFalso{}).ciclo(cancelado)
	nuevo(fuenteFalsa{pos: []ingest.PosicionNormalizada{{VehicleID: "d"}}}, registradorFalso{err: map[string]error{"d": context.Canceled}}).ciclo(cancelado)
	if s.Fallido() {
		t.Fatal("un apagado a medio ciclo no es una falla del canal")
	}
}
