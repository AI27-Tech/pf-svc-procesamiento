package procesamiento

import (
	"context"
	"encoding/base64"
	"log/slog"
	"net/http"
	"slices"
	"unicode/utf8"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
)

// paginaSinEnlazar es el tamaño de página de la lista; el contrato no lo fija.
const paginaSinEnlazar = 100

type lectorVehiculosVistos interface {
	VehiculosSinEnlazar(ctx context.Context, despues string, limite int) ([]VehiculoVisto, bool, error)
}

// LecturaSinEnlazar atiende listarVehiculosMotiveSinEnlazar (contrato
// procesamiento, tracer.53): los vehículos de Motive que tracking ya recibió y
// que no tienen enlace vigente (DEC-163 #15).
type LecturaSinEnlazar struct {
	vehiculos lectorVehiculosVistos
	logger    *slog.Logger
}

// NuevaLecturaSinEnlazar arma la lectura sobre el almacén. Un logger nil usa el
// de slog por defecto.
func NuevaLecturaSinEnlazar(a *Almacen, logger *slog.Logger) *LecturaSinEnlazar {
	return nuevaLecturaSinEnlazar(a, logger)
}

func nuevaLecturaSinEnlazar(v lectorVehiculosVistos, logger *slog.Logger) *LecturaSinEnlazar {
	if logger == nil {
		logger = slog.Default()
	}
	return &LecturaSinEnlazar{vehiculos: v, logger: logger}
}

// Routes monta GET /api/v1/vehiculos-motive/sin-enlazar detrás del JWT. Sin
// autenticador no monta nada: la ruta nunca queda abierta. Como Lectura, no
// consulta revocación de sesiones (deuda documentada en el README).
func (l *LecturaSinEnlazar) Routes(mux *http.ServeMux, a auth.Authenticator) {
	if a == nil {
		return
	}
	mux.Handle("GET /api/v1/vehiculos-motive/sin-enlazar", auth.Middleware(a, nil)(http.HandlerFunc(l.listar)))
}

// rolesSinEnlazar son los roles que enlazan (DEC-163 #3). Lista de permitidos:
// un rol nuevo o desconocido recibe 403. Es la misma lista que usa bff.
var rolesSinEnlazar = []string{"administrador", "coordinador", "jefe_operativo"}

func (l *LecturaSinEnlazar) listar(w http.ResponseWriter, r *http.Request) {
	// Expone vehicle_id, number y vin: solo audiencia Interna y solo los roles
	// que enlazan; la audiencia Cliente nunca.
	claims := auth.ClaimsFromContext(r.Context())
	if claims == nil {
		escribirError(w, r, l.logger, platformerrors.NewNoAutorizado("procesamiento: petición sin autenticar"))
		return
	}
	if claims.Audiencia != auth.AudienciaInterno || !slices.Contains(rolesSinEnlazar, claims.Rol) {
		escribirError(w, r, l.logger, platformerrors.NewProhibido("procesamiento: sin facultad para listar vehículos sin enlazar"))
		return
	}
	despues, err := decodificarCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		escribirError(w, r, l.logger, err)
		return
	}
	vistos, hayMas, err := l.vehiculos.VehiculosSinEnlazar(r.Context(), despues, paginaSinEnlazar)
	if err != nil {
		escribirError(w, r, l.logger, err)
		return
	}
	pagina := procclient.PaginaVehiculosMotiveVistos{Items: make([]procclient.VehiculoMotiveVisto, 0, len(vistos))}
	for _, v := range vistos {
		pagina.Items = append(pagina.Items, procclient.VehiculoMotiveVisto{
			Fuente: v.Fuente, VehicleId: v.VehicleID, Number: v.Number, Vin: v.VIN,
			PrimeraMuestraEn: v.PrimeraMuestraEn.UTC(), UltimaMuestraEn: v.UltimaMuestraEn.UTC(), // MarcaTiempo es UTC
		})
	}
	if hayMas {
		c := base64.RawURLEncoding.EncodeToString([]byte(vistos[len(vistos)-1].VehicleID))
		pagina.CursorSiguiente = &c
	}
	escribirJSON(w, http.StatusOK, pagina)
}

// decodificarCursor devuelve el vehicle_id tras el cual seguir. El cursor es
// opaco para el cliente: aquí es el vehicle_id en base64 URL.
func decodificarCursor(c string) (string, error) {
	if c == "" {
		return "", nil
	}
	b, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil || len(b) == 0 || !utf8.Valid(b) {
		return "", platformerrors.NewValidacion("procesamiento: cursor inválido")
	}
	return string(b), nil
}
