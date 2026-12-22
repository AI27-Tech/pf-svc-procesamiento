package procesamiento

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/google/uuid"
)

// Estado del canal de entrada de GPS (E2-T15, DEC-170 #3, #10, #12 a #18,
// contrato tracer.56 obtenerCanalViaje).
//
// El estado es GLOBAL del proceso (un solo proveedor): caído solo si la última
// consulta a Motive falló (error HTTP o paginación incompleta, DEC-170 #18). Un
// fallo local al registrar una posición no cuenta. Vive en memoria: tras un
// reinicio arranca en normal y `desde` se pierde (UNA instancia, ver README).

// EstadoCanal es el estado del canal. Desde solo tiene sentido con Caido.
type EstadoCanal struct {
	Caido bool
	Desde time.Time
	// SinCiclo: aún no hubo consulta a Motive (antes del primer ciclo o sin
	// MOTIVE_API_KEY). No hay evidencia: la ruta responde 204 (DEC-170 #17c).
	SinCiclo bool
}

// FuenteCanal es lo que el detector y la lectura necesitan del canal. *Canal la cumple.
type FuenteCanal interface {
	Estado(ctx context.Context) (EstadoCanal, error)
}

// Canal deriva el estado del sondeo y recuerda desde cuándo está caído.
type Canal struct {
	sondeo *SondeoExitoso
	reloj  Reloj
	log    *slog.Logger

	mu     sync.Mutex
	actual EstadoCanal
}

// NuevoCanal arma el canal sobre el mismo sondeo que usan el polling y el detector.
func NuevoCanal(sondeo *SondeoExitoso, reloj Reloj, log *slog.Logger) (*Canal, error) {
	if sondeo == nil || reloj == nil {
		return nil, errors.New("procesamiento: el canal requiere sondeo y reloj")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Canal{sondeo: sondeo, reloj: reloj, log: log}, nil
}

// Estado evalúa el canal ahora. `desde` es el reloj de la primera evaluación que
// lo vio caído y se conserva en las siguientes; vuelve a normal con un ciclo cuya
// consulta salió bien. Lee y escribe bajo el mismo candado: una lectura vieja no
// puede pisar un restablecimiento ni cambiar `desde`. Hoy nunca devuelve error;
// el puerto lo conserva para una fuente que pueda fallar.
func (c *Canal) Estado(context.Context) (EstadoCanal, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	caido := c.sondeo.Fallido()
	switch {
	case caido && !c.actual.Caido:
		c.actual = EstadoCanal{Caido: true, Desde: c.reloj.Ahora().UTC()}
		c.log.Warn("canal de entrada de GPS caído", slog.Time("desde", c.actual.Desde))
	case !caido && c.actual.Caido:
		c.log.Info("canal de entrada de GPS restablecido", slog.Time("desde", c.actual.Desde))
		c.actual = EstadoCanal{}
	}
	e := c.actual
	e.SinCiclo = !c.sondeo.Consultado()
	return e, nil
}

// Los puertos los declara el consumidor; ProyeccionAsignacion y Almacen los cumplen.
type (
	viajesCanal interface {
		Viaje(ctx context.Context, viajeID string) (UnidadViaje, error)
		ViajeEnCurso(ctx context.Context, unidadID string) (UnidadViaje, bool, error)
	}
	enlacesCanal interface {
		TieneGPSEnlazado(ctx context.Context, unidadID string) (bool, error)
	}
)

// LecturaCanal atiende obtenerCanalViaje (contrato procesamiento, tracer.56).
type LecturaCanal struct {
	viajes viajesCanal
	gps    enlacesCanal
	canal  FuenteCanal
	logger *slog.Logger
	// cache guarda por viaje si está afectado (DEC-176 #1): es la parte que va a
	// la base. El estado global del canal depende del reloj y se evalúa siempre.
	cache *viajeCache[bool]
}

// NuevaLecturaCanal arma la lectura. version es la versión de datos del
// proceso, la misma que suben el polling y las proyecciones; es obligatoria. Un
// logger nil usa el de slog por defecto.
func NuevaLecturaCanal(v *ProyeccionAsignacion, a *Almacen, c *Canal, version *atomic.Uint64, logger *slog.Logger) *LecturaCanal {
	return nuevaLecturaCanal(v, a, c, version, logger)
}

func nuevaLecturaCanal(v viajesCanal, g enlacesCanal, c FuenteCanal, version *atomic.Uint64, logger *slog.Logger) *LecturaCanal {
	if logger == nil {
		logger = slog.Default()
	}
	return &LecturaCanal{viajes: v, gps: g, canal: c, logger: logger, cache: newViajeCache[bool](version)}
}

// Routes monta GET /api/v1/viajes/{id}/canal detrás del JWT. Sin autenticador no
// monta nada: la ruta nunca queda abierta. Como Lectura, no consulta revocación
// de sesiones (deuda documentada en el README).
func (l *LecturaCanal) Routes(mux *http.ServeMux, a auth.Authenticator) {
	if a == nil {
		return
	}
	mux.Handle("GET /api/v1/viajes/{id}/canal", auth.Middleware(a, nil)(http.HandlerFunc(l.obtener)))
}

// afectado: el viaje está en curso y al menos una unidad de su escolta (la que
// ViajeEnCurso resuelve a este viaje, como en las posiciones) tiene GPS enlazado.
func (l *LecturaCanal) afectado(ctx context.Context, v UnidadViaje) (bool, error) {
	if !slices.Contains(estadosEnCurso, v.Estado) {
		return false, nil
	}
	for _, id := range v.UnidadesIDs {
		enCurso, ok, err := l.viajes.ViajeEnCurso(ctx, id)
		if err != nil {
			return false, err
		}
		if !ok || enCurso.ViajeID != v.ViajeID {
			continue
		}
		if gps, err := l.gps.TieneGPSEnlazado(ctx, id); err != nil || gps {
			return gps, err
		}
	}
	return false, nil
}

func (l *LecturaCanal) obtener(w http.ResponseWriter, r *http.Request) {
	// Solo audiencia Interna (DEC-172 #5); el rol fino lo decide bff y aquí es
	// defensa en profundidad con la misma lista que las posiciones.
	claims := auth.ClaimsFromContext(r.Context())
	if claims == nil {
		escribirError(w, r, l.logger, platformerrors.NewNoAutorizado("procesamiento: petición sin autenticar"))
		return
	}
	if claims.Audiencia != auth.AudienciaInterno || !slices.Contains(rolesConPosiciones, claims.Rol) {
		escribirError(w, r, l.logger, platformerrors.NewProhibido("procesamiento: sin facultad para leer el canal"))
		return
	}
	// Un id que no es UUID no puede existir en la proyección: 404.
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		escribirError(w, r, l.logger, errViajeNoProyectado())
		return
	}
	afectado, err := l.Afectado(r.Context(), id)
	if err != nil {
		escribirError(w, r, l.logger, err)
		return
	}
	if !afectado {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	e, err := l.canal.Estado(r.Context())
	if err != nil {
		// Sin valor anterior que ofrecer con certeza: falla, y bff lo trata como «sin información».
		escribirError(w, r, l.logger, err)
		return
	}
	if e.SinCiclo {
		w.WriteHeader(http.StatusNoContent) // ausente = «sin información», no `normal` sin evidencia
		return
	}
	escribirJSON(w, http.StatusOK, e.senal())
}

// senal es el estado del canal en la forma del contrato.
func (e EstadoCanal) senal() procclient.CanalSenal {
	if !e.Caido {
		return procclient.CanalSenal{Estado: procclient.EstadoCanalSenalNormal}
	}
	desde := e.Desde.UTC()
	return procclient.CanalSenal{Estado: procclient.EstadoCanalSenalCaido, Desde: &desde}
}

// Afectado dice si el viaje está afectado por el canal, con la caché por viaje
// (DEC-176 #1). NoEncontrado si el viaje no está proyectado.
func (l *LecturaCanal) Afectado(ctx context.Context, viajeID uuid.UUID) (bool, error) {
	return l.cache.get(ctx, viajeID, func(ctx context.Context) (bool, error) {
		v, err := l.viajes.Viaje(ctx, viajeID.String())
		if err != nil {
			return false, err
		}
		return l.afectado(ctx, v)
	})
}
