package procesamiento

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/google/uuid"
)

// Estado del canal de entrada de GPS (E2-T15, DEC-170 #3, #10, #12 a #17,
// contrato tracer.56 obtenerCanalViaje).
//
// El estado es GLOBAL del proceso (un solo proveedor): caído si el último ciclo
// de polling terminó con error (SondeoExitoso.Fallido, mismo criterio de ciclo
// exitoso que el detector) o, solo con la segunda señal activa, si hay al menos
// DOS unidades en marcha y ninguna reportó en N segundos. Vive en memoria: tras
// un reinicio arranca en normal y `desde` se pierde (UNA instancia, ver README).

// EstadoCanal es el estado del canal. Desde solo tiene sentido con Caido.
type EstadoCanal struct {
	Caido bool
	Desde time.Time
}

// FuenteCanal es lo que el detector y la lectura necesitan del canal. *Canal la cumple.
type FuenteCanal interface {
	Estado(ctx context.Context) (EstadoCanal, error)
}

type unidadesEnCurso interface {
	UnidadesEnCurso(ctx context.Context) ([]string, error)
}

// Canal calcula el estado y recuerda desde cuándo está caído.
type Canal struct {
	sondeo     *SondeoExitoso
	unidades   unidadesEnCurso
	posiciones posicionesDetector
	reloj      Reloj
	silencio   time.Duration
	log        *slog.Logger

	mu     sync.Mutex
	actual EstadoCanal
}

// NuevoCanal arma el canal. silencio es N: segundos sin que reporte ninguna
// unidad en marcha para la segunda señal; 0 la apaga. No hay valor por omisión:
// lo fija el Lead con datos (DEC-170 #10).
func NuevoCanal(sondeo *SondeoExitoso, v *ProyeccionAsignacion, a *Almacen, reloj Reloj, silencio time.Duration, log *slog.Logger) (*Canal, error) {
	if sondeo == nil || v == nil || a == nil || reloj == nil {
		return nil, errors.New("procesamiento: el canal requiere sondeo, proyección, almacén y reloj")
	}
	return nuevoCanal(sondeo, v, a, reloj, silencio, log)
}

func nuevoCanal(sondeo *SondeoExitoso, u unidadesEnCurso, p posicionesDetector, reloj Reloj, silencio time.Duration, log *slog.Logger) (*Canal, error) {
	if silencio < 0 {
		return nil, errors.New("procesamiento: el silencio del canal no puede ser negativo")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Canal{sondeo: sondeo, unidades: u, posiciones: p, reloj: reloj, silencio: silencio, log: log}, nil
}

// Estado evalúa el canal ahora. `desde` es el reloj de la primera evaluación que
// lo vio caído y se conserva en las siguientes; vuelve a normal solo cuando
// ninguna de las dos señales sigue activa. Si la consulta de unidades falla
// devuelve el último estado conocido junto con el error.
func (c *Canal) Estado(ctx context.Context) (EstadoCanal, error) {
	caido := c.sondeo.Fallido()
	var errSenal error
	// La segunda señal solo aplica con un sondeo exitoso previo: tras un arranque
	// las muestras guardadas son viejas y no dicen nada del canal.
	if _, hubo := c.sondeo.Ultimo(); !caido && hubo && c.silencio > 0 {
		caido, errSenal = c.ningunaReporto(ctx)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if errSenal != nil {
		return c.actual, errSenal
	}
	switch {
	case caido && !c.actual.Caido:
		c.actual = EstadoCanal{Caido: true, Desde: c.reloj.Ahora().UTC()}
		c.log.Warn("canal de entrada de GPS caído", slog.Time("desde", c.actual.Desde))
	case !caido && c.actual.Caido:
		c.log.Info("canal de entrada de GPS restablecido", slog.Time("desde", c.actual.Desde))
		c.actual = EstadoCanal{}
	}
	return c.actual, nil
}

// ningunaReporto es la segunda señal: al menos dos unidades en marcha (última
// muestra en marcha, DEC-165 #2) y ninguna con una muestra recibida en los
// últimos N segundos. Con menos de dos no aplica (DEC-170 #14d).
//
// shortcut: una unidad con muestra «en marcha» vieja (dispositivo desconectado)
// cuenta como en marcha; con dos así y nadie más en marcha, la señal se activa
// sin que el canal falle. Acotarla por antigüedad cuando el Lead fije N con datos.
func (c *Canal) ningunaReporto(ctx context.Context) (bool, error) {
	ids, err := c.unidades.UnidadesEnCurso(ctx)
	if err != nil {
		return false, err
	}
	corte := c.reloj.Ahora().Add(-c.silencio)
	enMarcha := 0
	for _, id := range ids {
		p, err := c.posiciones.PosicionVigente(ctx, id)
		if platformerrors.AsCategory(err) == platformerrors.CategoryNoEncontrado {
			continue
		}
		if err != nil {
			return false, err
		}
		if (Muestra{LocatedAt: p.LocatedAt, Velocidad: p.Velocidad, Estado: p.EstadoVehiculo}).clasificar() != claseEnMarcha {
			continue
		}
		if !p.ReceivedAt.Before(corte) {
			return false, nil // alguien reportó: el canal entrega
		}
		enMarcha++
	}
	return enMarcha >= 2, nil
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
}

// NuevaLecturaCanal arma la lectura. Un logger nil usa el de slog por defecto.
func NuevaLecturaCanal(v *ProyeccionAsignacion, a *Almacen, c *Canal, logger *slog.Logger) *LecturaCanal {
	return nuevaLecturaCanal(v, a, c, logger)
}

func nuevaLecturaCanal(v viajesCanal, g enlacesCanal, c FuenteCanal, logger *slog.Logger) *LecturaCanal {
	if logger == nil {
		logger = slog.Default()
	}
	return &LecturaCanal{viajes: v, gps: g, canal: c, logger: logger}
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
		escribirError(w, l.logger, platformerrors.NewNoAutorizado("procesamiento: petición sin autenticar"))
		return
	}
	if claims.Audiencia != auth.AudienciaInterno || !slices.Contains(rolesConPosiciones, claims.Rol) {
		escribirError(w, l.logger, platformerrors.NewProhibido("procesamiento: sin facultad para leer el canal"))
		return
	}
	// Un id que no es UUID no puede existir en la proyección: 404.
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		escribirError(w, l.logger, errViajeNoProyectado())
		return
	}
	v, err := l.viajes.Viaje(r.Context(), id.String())
	if err != nil {
		escribirError(w, l.logger, err)
		return
	}
	afectado, err := l.afectado(r.Context(), v)
	if err != nil {
		escribirError(w, l.logger, err)
		return
	}
	if !afectado {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	e, err := l.canal.Estado(r.Context())
	if err != nil {
		// Sin valor anterior que ofrecer con certeza: falla, y bff lo trata como «sin información».
		escribirError(w, l.logger, err)
		return
	}
	salida := procclient.CanalSenal{Estado: procclient.EstadoCanalSenalNormal}
	if e.Caido {
		desde := e.Desde.UTC()
		salida = procclient.CanalSenal{Estado: procclient.EstadoCanalSenalCaido, Desde: &desde}
	}
	escribirJSON(w, http.StatusOK, salida)
}
