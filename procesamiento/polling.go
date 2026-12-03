package procesamiento

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

// IntervaloPollingPrueba es la cadencia por defecto del polling.
//
// ATENCIÓN: 30 s es SOLO para la prueba local (DEC-159 #16.9). No es el valor de
// producción: el Lead anticipa que en producción será menor, y se fija después de
// medir la cadencia real de los vehículos y el costo de la API de Motive.
const IntervaloPollingPrueba = 30 * time.Second

// intervaloMinimo protege a Motive de una configuración que lo martille.
const intervaloMinimo = time.Second

// holguraReady es el margen sobre 3 intervalos antes de que Ready diga que el
// worker dejó de dar ciclos (cubre ciclos con varias páginas lentas).
const holguraReady = 2 * time.Minute

type (
	// FuentePosiciones entrega las posiciones vigentes de un proveedor.
	// ingest.ClienteMotive la cumple.
	FuentePosiciones interface {
		Posiciones(ctx context.Context) ([]ingest.PosicionNormalizada, error)
	}
	// RegistradorAtribuido atribuye y registra una posición. Atribuidor lo cumple.
	RegistradorAtribuido interface {
		Registrar(ctx context.Context, n ingest.PosicionNormalizada) (Resultado, error)
	}
)

// ResumenCiclo cuenta lo ocurrido en un ciclo de polling. Son solo conteos: no
// llevan coordenadas, VIN ni identificadores.
type ResumenCiclo struct {
	Recibidas    int
	Duplicadas   int
	NoAtribuidas int
	SinViaje     int
	Errores      int
}

// Polling consulta la fuente cada intervalo y registra cada posición. Cumple
// worker.Worker: platform-go/worker lo arranca, publica su readiness y espera el
// drenado al cancelar el contexto.
type Polling struct {
	// Esperar bloquea hasta que pase d o se cancele ctx (en cuyo caso devuelve
	// ctx.Err()). nil usa un temporizador real; las pruebas inyectan uno propio.
	Esperar func(ctx context.Context, d time.Duration) error

	fuente    FuentePosiciones
	registro  RegistradorAtribuido
	intervalo time.Duration
	reloj     Reloj
	log       *slog.Logger

	corriendo atomic.Bool
	actividad atomic.Int64 // UnixNano del último inicio o fin de ciclo
}

// NuevoPolling valida el intervalo (mínimo 1 s) y arma el worker.
func NuevoPolling(f FuentePosiciones, r RegistradorAtribuido, intervalo time.Duration, reloj Reloj, log *slog.Logger) (*Polling, error) {
	if f == nil || r == nil || reloj == nil {
		return nil, errors.New("procesamiento: polling requiere fuente, registrador y reloj")
	}
	if intervalo < intervaloMinimo {
		return nil, fmt.Errorf("procesamiento: intervalo de polling %s menor al mínimo %s", intervalo, intervaloMinimo)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Polling{fuente: f, registro: r, intervalo: intervalo, reloj: reloj, log: log}, nil
}

// Name implementa worker.Worker.
func (p *Polling) Name() string { return "motive-polling" }

// Ready implementa worker.Worker: sano si está corriendo y sigue dando ciclos.
// Un fallo de Motive no lo tumba (se ve en logs): evita sacar el servicio de
// rotación por una dependencia externa.
func (p *Polling) Ready(_ context.Context) error {
	if !p.corriendo.Load() {
		return errors.New("polling no iniciado")
	}
	ultima := time.Unix(0, p.actividad.Load())
	if p.reloj.Ahora().Sub(ultima) > 3*p.intervalo+holguraReady {
		return errors.New("polling sin ciclos recientes")
	}
	return nil
}

// Run implementa worker.Worker: un ciclo inmediato y luego uno por intervalo,
// hasta que ctx se cancele. Cancelar interrumpe el ciclo en curso y devuelve nil.
func (p *Polling) Run(ctx context.Context) error {
	p.corriendo.Store(true)
	defer p.corriendo.Store(false)
	p.marcar()

	esperar := p.Esperar
	if esperar == nil {
		esperar = esperarReal
	}
	for {
		p.ciclo(ctx)
		if err := esperar(ctx, p.intervalo); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

func (p *Polling) marcar() { p.actividad.Store(p.reloj.Ahora().UnixNano()) }

// ciclo pide las posiciones y las registra una a una. Un error en una posición no
// frena a las demás; solo se loguea el primero para no inundar el log.
func (p *Polling) ciclo(ctx context.Context) ResumenCiclo {
	inicio := p.reloj.Ahora()
	defer p.marcar()

	var r ResumenCiclo
	posiciones, err := p.fuente.Posiciones(ctx)
	if err != nil {
		if ctx.Err() == nil {
			p.log.Warn("polling: fallo la consulta al proveedor", slog.Any("error", err))
		}
		r.Errores++
		return r
	}
	r.Recibidas = len(posiciones)

	var primero error
	for _, pos := range posiciones {
		res, err := p.registro.Registrar(ctx, pos)
		if err != nil {
			r.Errores++
			if primero == nil {
				primero = err
			}
			continue
		}
		if res.Duplicada {
			r.Duplicadas++
		}
		if res.NoAtribuida {
			r.NoAtribuidas++
		}
		if res.SinViaje {
			r.SinViaje++
		}
	}
	if primero != nil && ctx.Err() == nil {
		p.log.Warn("polling: error al registrar posiciones", slog.Int("errores", r.Errores), slog.Any("primer_error", primero))
	}
	p.log.Info("polling: ciclo terminado",
		slog.Int("recibidas", r.Recibidas),
		slog.Int("duplicadas", r.Duplicadas),
		slog.Int("no_atribuidas", r.NoAtribuidas),
		slog.Int("sin_viaje", r.SinViaje),
		slog.Int("errores", r.Errores),
		slog.Duration("duracion", p.reloj.Ahora().Sub(inicio)))
	return r
}

func esperarReal(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
