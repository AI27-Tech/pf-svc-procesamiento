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
// producción: el polling de producción debe ser de IntervaloPollingMeta o menos.
const IntervaloPollingPrueba = 30 * time.Second

// IntervaloPollingMeta es la cadencia máxima de polling en producción para que la
// alerta de pérdida de señal (90 s por omisión) no llegue tarde (DEC-166 #11). Es solo la meta: el valor se
// configura con MOTIVE_POLL_INTERVAL y arriba de la meta se avisa en el log. El
// webhook de Motive, que llega con AWS (DEC-159 #16.14), reemplaza esta consulta.
const IntervaloPollingMeta = 15 * time.Second

// intervaloMinimo protege a Motive de una configuración que lo martille.
const intervaloMinimo = time.Second

// holguraReady es el margen sobre 3 intervalos antes de que Ready diga que el
// worker dejó de dar ciclos (cubre ciclos con varias páginas lentas).
const holguraReady = 2 * time.Minute

type (
	// FuentePosiciones entrega las posiciones vigentes de un proveedor.
	// ingest.ClienteMotive la cumple.
	FuentePosiciones interface {
		Posiciones(ctx context.Context) ([]ingest.PosicionNormalizada, ingest.Omitidas, error)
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
	// Omitidas son los vehículos descartados por datos inválidos, por causa.
	Omitidas ingest.Omitidas
}

// Polling consulta la fuente cada intervalo y registra cada posición. Cumple
// worker.Worker: platform-go/worker lo arranca, publica su readiness y espera el
// drenado al cancelar el contexto.
type Polling struct {
	// Esperar bloquea hasta que pase d o se cancele ctx (en cuyo caso devuelve
	// ctx.Err()). nil usa un temporizador real; las pruebas inyectan uno propio.
	Esperar func(ctx context.Context, d time.Duration) error

	// Barrido corre al final de cada ciclo y devuelve cuántas muestras completó
	// (Almacen.Barrer). nil lo omite. Un fallo se loguea y no detiene el polling.
	Barrido func(ctx context.Context) (int64, error)

	// Sondeo recibe el inicio de cada ciclo exitoso (consulta completa sin error y todas las
	// posiciones registradas). Lo lee el detector de sin señal. nil lo omite.
	Sondeo *SondeoExitoso

	fuente    FuentePosiciones
	registro  RegistradorAtribuido
	intervalo time.Duration
	reloj     Reloj
	log       *slog.Logger
	// version es la versión de datos que invalida la caché del mapa (DEC-176 #1).
	version *atomic.Uint64

	corriendo atomic.Bool
	actividad atomic.Int64 // UnixNano del último inicio o fin de ciclo
	// erroresSeguidos cuenta los ciclos consecutivos con error; solo lo toca el
	// goroutine de Run. Hace visible en el log un fallo persistente (p. ej. 401)
	// sin cambiar Ready.
	erroresSeguidos int
}

// NuevoPolling valida el intervalo (mínimo 1 s) y arma el worker. version es la
// versión de datos del proceso: sube al terminar cada ciclo.
func NuevoPolling(f FuentePosiciones, r RegistradorAtribuido, intervalo time.Duration, reloj Reloj, version *atomic.Uint64, log *slog.Logger) (*Polling, error) {
	if f == nil || r == nil || reloj == nil || version == nil {
		return nil, errors.New("procesamiento: polling requiere fuente, registrador, reloj y versión")
	}
	if intervalo < intervaloMinimo {
		return nil, fmt.Errorf("procesamiento: intervalo de polling %s menor al mínimo %s", intervalo, intervaloMinimo)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Polling{fuente: f, registro: r, intervalo: intervalo, reloj: reloj, log: log, version: version}, nil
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
		p.barrer(ctx)
		p.version.Add(1) // el ciclo terminó: la caché del mapa vuelve a leer la base
		if err := esperar(ctx, p.intervalo); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// barrer completa las muestras que la carrera ingesta/evento dejó sin unidad.
func (p *Polling) barrer(ctx context.Context) {
	if p.Barrido == nil || ctx.Err() != nil {
		return
	}
	n, err := p.Barrido(ctx)
	switch {
	case err != nil && ctx.Err() == nil:
		p.log.Warn("polling: falló el barrido de muestras sin unidad", slog.Any("error", err))
	case n > 0:
		p.log.Info("polling: muestras sin unidad completadas por el barrido", slog.Int64("completadas", n))
	}
}

func (p *Polling) marcar() { p.actividad.Store(p.reloj.Ahora().UnixNano()) }

// ciclo pide las posiciones y las registra una a una. Un error en una posición no
// frena a las demás; solo se loguea el primero para no inundar el log.
func (p *Polling) ciclo(ctx context.Context) ResumenCiclo {
	inicio := p.reloj.Ahora()
	defer p.marcar()

	var r ResumenCiclo
	posiciones, omitidas, err := p.fuente.Posiciones(ctx)
	if errors.Is(err, ingest.ErrPaginacionIncompleta) {
		// Lo leído se registra igual, pero el ciclo cuenta como fallido: no hay
		// sondeo exitoso con la flota incompleta.
		r.Errores++
		if p.Sondeo != nil && ctx.Err() == nil {
			p.Sondeo.FijarFallo(true)
		}
		p.log.Warn("polling: paginación incompleta; el ciclo no marca el sondeo", slog.Any("error", err))
	} else if err != nil {
		r.Errores++
		if ctx.Err() == nil {
			if p.Sondeo != nil {
				p.Sondeo.FijarFallo(true)
			}
			p.erroresSeguidos++
			p.log.Warn("polling: fallo la consulta al proveedor",
				slog.Any("error", err),
				slog.Int("ciclos_error_consecutivos", p.erroresSeguidos))
		}
		return r
	}
	if err == nil && p.Sondeo != nil {
		p.Sondeo.FijarFallo(false) // la consulta salió bien; un fallo al registrar no es del canal
	}
	r.Recibidas = len(posiciones)
	r.Omitidas = omitidas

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
	if r.Errores > 0 && ctx.Err() == nil {
		p.erroresSeguidos++
	} else if r.Errores == 0 {
		p.erroresSeguidos = 0
	}
	// Se marca al final: antes de registrar, el detector vería el instante nuevo
	// con muestras viejas. inicio es conservador: la respuesta es de después.
	if r.Errores == 0 && p.Sondeo != nil {
		p.Sondeo.Marcar(inicio)
	}
	if primero != nil && ctx.Err() == nil {
		p.log.Warn("polling: error al registrar posiciones; el sondeo no avanza y la detección se frena, pero el canal no cuenta como caído",
			slog.Int("errores", r.Errores), slog.Any("primer_error", primero))
	}
	p.log.Info("polling: ciclo terminado",
		slog.Int("recibidas", r.Recibidas),
		slog.Int("duplicadas", r.Duplicadas),
		slog.Int("no_atribuidas", r.NoAtribuidas),
		slog.Int("sin_viaje", r.SinViaje),
		slog.Int("errores", r.Errores),
		slog.Int("omitidas", r.Omitidas.Total()),
		slog.Int("omitidas_sin_ubicacion", r.Omitidas.SinUbicacion),
		slog.Int("omitidas_coordenadas_invalidas", r.Omitidas.CoordenadasInvalidas),
		slog.Int("omitidas_fecha_invalida", r.Omitidas.FechaInvalida),
		slog.Int("omitidas_otras", r.Omitidas.Otras),
		slog.Int("ciclos_error_consecutivos", p.erroresSeguidos),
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
