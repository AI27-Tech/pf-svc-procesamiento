package procesamiento

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"log/slog"
	"net/http"
	"slices"
	"sync/atomic"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

// Lectura de flota (DEC-179, contrato tracer.58 listarEstadoVivoFlota): las
// posiciones de los viajes en curso de un alcance de clientes, agrupadas por
// viaje y con el canal una sola vez.
//
// Modelo de confianza: bff es el ÚNICO llamador. `alcance` y `cliente_id` se
// aceptan tal cual, sin verificarlos contra el token: un token interno de
// cualquier rol de la lista pasa la comprobación de audiencia. La ruta no debe
// publicarse por el gateway público; este servicio no tiene cómo imponerlo.

const (
	// paginaFlota es el tamaño de página del contrato (sin parámetro de tamaño).
	paginaFlota = 200
	// maxClientesFlota es el maxItems de `cliente_id` del contrato.
	maxClientesFlota = 150
	// concurrenciaFlota acota las lecturas por viaje en vuelo de una petición.
	concurrenciaFlota = 8
)

type (
	posicionesFlota interface {
		Listar(ctx context.Context, viajeID uuid.UUID) (procclient.PosicionesViaje, error)
	}
	afectadosFlota interface {
		Afectado(ctx context.Context, viajeID uuid.UUID) (bool, error)
	}
	viajesFlota interface {
		ViajesEnCurso(ctx context.Context, todos bool, clientes []string, despues string, limite int) ([]UnidadViaje, error)
	}
)

// LecturaFlota atiende listarEstadoVivoFlota. Reutiliza la caché por viaje de
// las posiciones (Lectura) y del canal (LecturaCanal): la lista de viajes se lee
// siempre, las posiciones y el aviso salen de caché invalidada por versión.
type LecturaFlota struct {
	viajes     viajesFlota
	posiciones posicionesFlota
	afectados  afectadosFlota
	canal      FuenteCanal
	reloj      Reloj
	logger     *slog.Logger
}

// NuevaLecturaFlota arma la lectura sobre la proyección y las lecturas por viaje.
// Un logger nil usa el de slog por defecto.
func NuevaLecturaFlota(p *ProyeccionAsignacion, pos *Lectura, c *LecturaCanal, canal FuenteCanal, reloj Reloj, logger *slog.Logger) *LecturaFlota {
	return nuevaLecturaFlota(p, pos, c, canal, reloj, logger)
}

func nuevaLecturaFlota(v viajesFlota, pos posicionesFlota, a afectadosFlota, canal FuenteCanal, reloj Reloj, logger *slog.Logger) *LecturaFlota {
	if logger == nil {
		logger = slog.Default()
	}
	return &LecturaFlota{viajes: v, posiciones: pos, afectados: a, canal: canal, reloj: reloj, logger: logger}
}

// Routes monta GET /api/v1/flota/estado-vivo detrás del JWT. Sin autenticador no
// monta nada: la ruta nunca queda abierta.
func (l *LecturaFlota) Routes(mux *http.ServeMux, a auth.Authenticator) {
	if a == nil {
		return
	}
	mux.Handle("GET /api/v1/flota/estado-vivo", auth.Middleware(a, nil)(http.HandlerFunc(l.listar)))
}

// Listar devuelve una página de la flota. despues es el viaje_id del cursor
// (vacío = primera página). Lee paginaFlota+1 viajes: solo si existe el último
// emite cursor, así la página que termina en el último viaje no lleva otra vacía.
func (l *LecturaFlota) Listar(ctx context.Context, todos bool, clientes []string, despues string) (procclient.EstadoVivoFlota, error) {
	salida := procclient.EstadoVivoFlota{Viajes: []procclient.ViajeEstadoVivo{}}
	vs, err := l.viajes.ViajesEnCurso(ctx, todos, clientes, despues, paginaFlota+1)
	if err != nil {
		return salida, err
	}
	if len(vs) > paginaFlota {
		vs = vs[:paginaFlota]
		c := codificarCursorFlota(vs[paginaFlota-1].ViajeID)
		salida.CursorSiguiente = &c
	}

	filas := make([]procclient.ViajeEstadoVivo, len(vs))
	var algunoAfectado atomic.Bool
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrenciaFlota)
	for i, v := range vs {
		g.Go(func() error {
			id, err := uuid.Parse(v.ViajeID)
			if err != nil {
				return errors.New("procesamiento: viaje proyectado con id que no es UUID")
			}
			cliente, err := uuid.Parse(v.ClienteID)
			if err != nil {
				return errors.New("procesamiento: viaje proyectado con cliente_id que no es UUID")
			}
			pos, err := l.posiciones.Listar(gctx, id)
			if err != nil {
				return err
			}
			afectado, err := l.afectados.Afectado(gctx, id)
			if err != nil {
				return err
			}
			if afectado {
				algunoAfectado.Store(true)
			}
			if pos.Posiciones == nil {
				pos.Posiciones = []procclient.PosicionUnidad{} // `[]`, no `null`
			}
			filas[i] = procclient.ViajeEstadoVivo{
				ViajeId: id, ClienteId: cliente, Estado: v.Estado,
				CanalAfectado: afectado, Posiciones: pos.Posiciones,
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return salida, err
	}
	salida.Viajes = filas

	if algunoAfectado.Load() {
		e, err := l.canal.Estado(ctx)
		if err != nil {
			return salida, err
		}
		if !e.SinCiclo { // sin ciclo no hay evidencia: ausente es «sin información»
			s := e.senal()
			salida.Canal = &s
		}
	}
	// El corte va al final: ninguna posición leída es posterior a él.
	salida.GeneradoEn = l.reloj.Ahora().UTC()
	return salida, nil
}

func (l *LecturaFlota) listar(w http.ResponseWriter, r *http.Request) {
	// Solo audiencia Interna (P10, DEC-172 #5). El rol es defensa en profundidad:
	// la misma lista que las posiciones. bff decide el rol real y el alcance.
	claims := auth.ClaimsFromContext(r.Context())
	if claims == nil {
		escribirError(w, r, l.logger, platformerrors.NewNoAutorizado("procesamiento: petición sin autenticar"))
		return
	}
	if claims.Audiencia != auth.AudienciaInterno || !slices.Contains(rolesConPosiciones, claims.Rol) {
		escribirError(w, r, l.logger, platformerrors.NewProhibido("procesamiento: sin facultad para leer la flota"))
		return
	}
	todos, clientes, despues, err := parametrosFlota(r)
	if err != nil {
		escribirError(w, r, l.logger, err)
		return
	}
	res, err := l.Listar(r.Context(), todos, clientes, despues)
	if err != nil {
		escribirError(w, r, l.logger, err)
		return
	}
	escribirJSON(w, http.StatusOK, res)
}

// parametrosFlota valida la consulta con las reglas del contrato. Los mensajes
// de error no repiten valores de la petición.
func parametrosFlota(r *http.Request) (todos bool, clientes []string, despues string, err error) {
	q := r.URL.Query()
	invalido := func(msg string) error { return platformerrors.NewValidacion("procesamiento: %s", msg) }
	switch a := q["alcance"]; {
	case len(a) != 1:
		return false, nil, "", invalido("alcance es obligatorio y va una vez")
	case a[0] == string(procclient.AlcanceFlotaTodos):
		todos = true
	case a[0] == string(procclient.AlcanceFlotaClientes):
	default:
		return false, nil, "", invalido("alcance debe ser todos o clientes")
	}
	ids := q["cliente_id"]
	if todos && len(ids) > 0 {
		return false, nil, "", invalido("alcance todos no admite cliente_id")
	}
	if len(ids) > maxClientesFlota {
		return false, nil, "", invalido("demasiados cliente_id")
	}
	for _, s := range ids {
		// Forma canónica: así coincide con el cliente_id que guarda la proyección.
		id, perr := uuid.Parse(s)
		if perr != nil {
			return false, nil, "", invalido("cliente_id inválido")
		}
		if c := id.String(); !slices.Contains(clientes, c) {
			clientes = append(clientes, c)
		}
	}
	if q.Has("cursor") {
		c := q["cursor"]
		if len(c) != 1 {
			return false, nil, "", invalido("cursor inválido")
		}
		if despues, err = decodificarCursorFlota(c[0]); err != nil {
			return false, nil, "", invalido("cursor inválido")
		}
	}
	return todos, clientes, despues, nil
}

// Cursor de flota: base64url sin relleno de versión (1 byte) + CRC32 de la
// versión y el viaje (4 bytes) + UUID del último viaje devuelto (16 bytes). Es
// opaco, no un UUID legible, y rechaza lo que este servicio no pudo emitir. No
// está firmado: alguien que lo fabrique con el formato correcto solo se
// reposiciona dentro del alcance que bff ya fijó en esa petición.
const versionCursorFlota = 1

func codificarCursorFlota(viajeID string) string {
	id := uuid.MustParse(viajeID) // ya validado por quien llama
	b := make([]byte, 21)
	b[0] = versionCursorFlota
	copy(b[5:], id[:])
	binary.BigEndian.PutUint32(b[1:5], crc32.ChecksumIEEE(append([]byte{b[0]}, id[:]...)))
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodificarCursorFlota(c string) (string, error) {
	b, err := base64.RawURLEncoding.Strict().DecodeString(c)
	if err != nil || len(b) != 21 || b[0] != versionCursorFlota {
		return "", errors.New("cursor inválido")
	}
	if binary.BigEndian.Uint32(b[1:5]) != crc32.ChecksumIEEE(append([]byte{b[0]}, b[5:]...)) {
		return "", errors.New("cursor inválido")
	}
	id, err := uuid.FromBytes(b[5:])
	if err != nil {
		return "", errors.New("cursor inválido")
	}
	return id.String(), nil
}
