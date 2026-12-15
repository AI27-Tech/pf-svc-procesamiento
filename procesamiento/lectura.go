package procesamiento

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync/atomic"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/google/uuid"
)

// Los puertos los declara el consumidor (Lectura). ProyeccionAsignacion y
// Almacen los cumplen.
type (
	lectorViajes interface {
		Viaje(ctx context.Context, viajeID string) (UnidadViaje, error)
		ViajeEnCurso(ctx context.Context, unidadID string) (UnidadViaje, bool, error)
	}
	lectorPosiciones interface {
		PosicionVigente(ctx context.Context, unidadID string) (Posicion, error)
		PosicionDeOtroCliente(ctx context.Context, unidadID, clienteID string, p Posicion) (bool, error)
	}
)

// Lectura atiende listarPosicionesViaje (contrato procesamiento, tracer.52):
// la última posición de cada unidad de la escolta de un viaje (DEC-159 #16.6).
type Lectura struct {
	viajes     lectorViajes
	posiciones lectorPosiciones
	logger     *slog.Logger
	// cache guarda la respuesta Interna por viaje (DEC-176 #1). Cliente no la usa.
	cache *viajeCache[procclient.PosicionesViaje]
}

// NuevaLectura arma la lectura sobre la proyección y el almacén. version es la
// versión de datos del proceso, la misma que suben el polling y las proyecciones;
// es obligatoria. Un logger nil usa el de slog por defecto.
func NuevaLectura(p *ProyeccionAsignacion, a *Almacen, version *atomic.Uint64, logger *slog.Logger) *Lectura {
	return nuevaLectura(p, a, version, logger)
}

func nuevaLectura(v lectorViajes, p lectorPosiciones, version *atomic.Uint64, logger *slog.Logger) *Lectura {
	if logger == nil {
		logger = slog.Default()
	}
	return &Lectura{viajes: v, posiciones: p, logger: logger, cache: newViajeCache[procclient.PosicionesViaje](version)}
}

// Listar devuelve las posiciones de la escolta vigente del viaje:
//
//   - Viaje no proyectado: NoEncontrado (404).
//   - Viaje fuera de curso: lista vacía, no error (el seguimiento de un viaje sin
//     salir o ya cerrado no tiene posición que mostrar).
//   - En curso: por cada unidad de la escolta, su posición vigente SOLO si
//     ViajeEnCurso(unidad) resuelve a este mismo viaje (misma regla que la
//     atribución, DEC-159 #6). Las unidades sin posición se omiten.
//
// La respuesta sale de la caché por versión (DEC-176 #1) y se comparte entre
// peticiones: quien la recibe no la modifica.
func (l *Lectura) Listar(ctx context.Context, viajeID uuid.UUID) (procclient.PosicionesViaje, error) {
	res, err := l.cache.get(ctx, viajeID, func(ctx context.Context) (procclient.PosicionesViaje, error) {
		v, err := l.viajes.Viaje(ctx, viajeID.String())
		if err != nil {
			return procclient.PosicionesViaje{}, err
		}
		return l.posicionesDe(ctx, viajeID, v, true)
	})
	if err != nil {
		return procclient.PosicionesViaje{ViajeId: viajeID, Posiciones: []procclient.PosicionUnidad{}}, err
	}
	return res, nil
}

// ListarDeCliente es Listar para la audiencia Cliente (DEC-159 #16.13): solo
// responde si el cliente_id del viaje en la proyección es el del tenant. Un
// viaje ajeno, inexistente o un tenant vacío dan el mismo NoEncontrado, para no
// revelar que el viaje existe.
//
// No usa la caché: la entrada Interna trae la dirección y se salta la cota entre
// clientes (PosicionDeOtroCliente).
func (l *Lectura) ListarDeCliente(ctx context.Context, viajeID uuid.UUID, tenantID string) (procclient.PosicionesViaje, error) {
	v, err := l.viajes.Viaje(ctx, viajeID.String())
	// tenant_id y cliente_id se comparan como UUID canónico en minúsculas, sin normalizar.
	if err == nil && (tenantID == "" || v.ClienteID != tenantID) {
		err = errViajeNoProyectado()
	}
	if err != nil {
		return procclient.PosicionesViaje{ViajeId: viajeID, Posiciones: []procclient.PosicionUnidad{}}, err
	}
	return l.posicionesDe(ctx, viajeID, v, false)
}

func errViajeNoProyectado() error {
	return platformerrors.NewNoEncontrado("procesamiento: viaje no proyectado")
}

// posicionesDe arma la respuesta. La dirección (sensible) solo se entrega con
// audiencia Interna; con Cliente va siempre null (contrato tracer.54).
func (l *Lectura) posicionesDe(ctx context.Context, viajeID uuid.UUID, v UnidadViaje, interna bool) (procclient.PosicionesViaje, error) {
	salida := procclient.PosicionesViaje{ViajeId: viajeID, Posiciones: []procclient.PosicionUnidad{}}
	if !slices.Contains(estadosEnCurso, v.Estado) {
		return salida, nil
	}
	for _, unidad := range v.UnidadesIDs {
		enCurso, ok, err := l.viajes.ViajeEnCurso(ctx, unidad)
		if err != nil {
			return salida, err
		}
		if !ok || enCurso.ViajeID != v.ViajeID {
			continue // la unidad atiende otro viaje en curso: su posición no es de este
		}
		p, err := l.posiciones.PosicionVigente(ctx, unidad)
		if platformerrors.AsCategory(err) == platformerrors.CategoryNoEncontrado {
			continue
		}
		if err != nil {
			return salida, err
		}
		if !interna {
			// Cota entre clientes: una muestra tomada en el servicio de otro cliente
			// no se muestra a este (DEC-165 #4 más cota de privacidad). Interna la ve.
			otro, err := l.posiciones.PosicionDeOtroCliente(ctx, unidad, v.ClienteID, p)
			if err != nil {
				return salida, err
			}
			if otro {
				continue
			}
		}
		unidadID, err := uuid.Parse(unidad)
		if err != nil {
			return salida, fmt.Errorf("procesamiento: unidad de la escolta con id inválido: %w", err)
		}
		var direccion *string
		if interna {
			direccion = p.Direccion
		}
		salida.Posiciones = append(salida.Posiciones, procclient.PosicionUnidad{
			UnidadId:       unidadID,
			Fuente:         procclient.PosicionUnidadFuente(p.Fuente),
			Objeto:         procclient.PosicionUnidadObjeto(p.Objeto),
			Lat:            p.Lat,
			Lon:            p.Lon,
			LocatedAt:      p.LocatedAt,
			ReceivedAt:     p.ReceivedAt,
			Rumbo:          p.Rumbo,
			Velocidad:      p.Velocidad,
			EstadoVehiculo: p.EstadoVehiculo,
			Direccion:      direccion,
		})
	}
	return salida, nil
}

// Routes monta GET /api/v1/viajes/{id}/posiciones detrás de la verificación del
// JWT. Sin autenticador no monta nada: la ruta nunca queda abierta. No consulta
// revocación de sesiones (procesamiento no tiene la arista restringida a
// identidad); bff la aplica antes de llamar. Es deuda documentada en el README.
func (l *Lectura) Routes(mux *http.ServeMux, a auth.Authenticator) {
	if a == nil {
		return
	}
	protegida := auth.Middleware(a, nil)(http.HandlerFunc(l.listar))
	mux.Handle("GET /api/v1/viajes/{id}/posiciones", protegida)
}

// rolesConPosiciones son los roles internos con facultad para leer posiciones.
// Lista de permitidos (DT-32 punto 2): un rol nuevo o desconocido recibe 403.
// Es la misma lista que rolesLecturaPosiciones del bff.
var rolesConPosiciones = []string{"administrador", "jefe_operativo", "monitorista", "supervisor", "coordinador"}

func (l *Lectura) listar(w http.ResponseWriter, r *http.Request) {
	// Servicio a servicio: audiencia Interno (rol fino aquí solo como defensa en
	// profundidad) o Cliente (limitada a los viajes de su tenant, DEC-159 #16.13).
	claims := auth.ClaimsFromContext(r.Context())
	if claims == nil {
		escribirError(w, r, l.logger, platformerrors.NewNoAutorizado("procesamiento: petición sin autenticar"))
		return
	}
	esCliente := claims.Audiencia == auth.AudienciaCliente
	esInterno := claims.Audiencia == auth.AudienciaInterno && slices.Contains(rolesConPosiciones, claims.Rol)
	if !esCliente && !esInterno {
		escribirError(w, r, l.logger, platformerrors.NewProhibido("procesamiento: sin facultad para leer posiciones"))
		return
	}
	// Un id que no es UUID no puede existir en la proyección: 404, no 400
	// (el contrato solo declara 401 y 404).
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		escribirError(w, r, l.logger, errViajeNoProyectado())
		return
	}
	var res procclient.PosicionesViaje
	if esCliente {
		res, err = l.ListarDeCliente(r.Context(), id, claims.TenantID)
	} else {
		res, err = l.Listar(r.Context(), id)
	}
	if err != nil {
		escribirError(w, r, l.logger, err)
		return
	}
	escribirJSON(w, http.StatusOK, res)
}

// statusClienteCerro es el 499 de facto: nadie lee la respuesta.
const statusClienteCerro = 499

func escribirJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// escribirError traduce la categoría de la plataforma a HTTP (I3). Los errores
// que no son de cliente se loguean y salen con un mensaje genérico: el detalle
// (SQL, ids) no viaja en la respuesta.
//
// Si el cliente cerró la lectura (el bff cancela a propósito el GET del canal),
// el error es suyo, no del servicio: nivel Debug y 499 sin cuerpo. Se decide por
// el contexto de la petición (r.Context().Err() == Canceled) además del error,
// así un `context canceled` de la base con la petición viva (p. ej. apagado del
// servicio) sigue saliendo como ERROR. Un timeout propio (DeadlineExceeded) es
// error del servicio y también sale como ERROR.
func escribirError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	if errors.Is(err, context.Canceled) && r.Context().Err() == context.Canceled {
		logger.Debug("lectura cancelada por el cliente", slog.Any("error", err))
		w.WriteHeader(statusClienteCerro)
		return
	}
	cat := platformerrors.AsCategory(err)
	codigo, mensaje := cat.String(), err.Error()
	switch cat {
	case platformerrors.CategoryNoAutorizado, platformerrors.CategoryProhibido, platformerrors.CategoryNoEncontrado, platformerrors.CategoryValidacion:
	default:
		logger.Error("lectura de posiciones falló", slog.Any("error", err))
		codigo, mensaje = "interno", "error interno" // 500 por defecto de la categoría desconocida
	}
	escribirJSON(w, cat.HTTPStatus(), procclient.Error{Codigo: codigo, Mensaje: mensaje})
}
