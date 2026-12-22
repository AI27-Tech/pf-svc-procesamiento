package procesamiento

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

// Ids sintéticos con forma de UUID.
const (
	viajeA   = "11111111-1111-4111-8111-111111111111"
	viajeB   = "22222222-2222-4222-8222-222222222222"
	unidad1  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
	unidad2  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2"
	unidad3  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3"
	tokenOK  = "token-interno"
	tokenCli = "token-cliente"
	// Cliente de otro tenant, roles internos sin facultad y audiencia desconocida.
	tokenAjeno    = "token-cliente-ajeno"
	tokenReaccion = "token-reaccion"
	tokenCotiz    = "token-cotizacion"
	tokenEjec     = "token-ejecutivo"
	tokenOtra     = "token-otra-audiencia"
	tokenSinTen   = "token-cliente-sin-tenant"
	tokenNuevoRol = "token-rol-interno-nuevo"
	clienteA      = "cli-a"
	clienteB      = "cli-b"
)

// Rol permitido pero audiencia Cliente: solo la comprobación de audiencia lo frena.
const tokenRolListaAudCliente = "token-rol-lista-audiencia-cliente"

type viajesFalso struct {
	viajes  map[string]UnidadViaje
	enCurso map[string]UnidadViaje // por unidad
	err     error
}

func (f viajesFalso) Viaje(_ context.Context, id string) (UnidadViaje, error) {
	if f.err != nil {
		return UnidadViaje{}, f.err
	}
	v, ok := f.viajes[id]
	if !ok {
		return UnidadViaje{}, platformerrors.NewNoEncontrado("procesamiento: viaje no proyectado")
	}
	return v, nil
}

func (f viajesFalso) ViajeEnCurso(_ context.Context, unidad string) (UnidadViaje, bool, error) {
	v, ok := f.enCurso[unidad]
	return v, ok, nil
}

type posicionesFalso map[string]Posicion

func (f posicionesFalso) PosicionVigente(_ context.Context, unidad string) (Posicion, error) {
	p, ok := f[unidad]
	if !ok {
		return Posicion{}, platformerrors.NewNoEncontrado("sin posición")
	}
	return p, nil
}

type autenticadorFalso struct{}

func (autenticadorFalso) VerifyToken(_ context.Context, t string) (*auth.Claims, error) {
	switch t {
	case tokenOK:
		return &auth.Claims{Subject: "s", Rol: "administrador", Audiencia: auth.AudienciaInterno}, nil
	case tokenCli:
		return &auth.Claims{Subject: "c", Rol: "cliente", TenantID: clienteA, Audiencia: auth.AudienciaCliente}, nil
	case tokenAjeno:
		return &auth.Claims{Subject: "c", Rol: "cliente", TenantID: clienteB, Audiencia: auth.AudienciaCliente}, nil
	case tokenReaccion:
		return &auth.Claims{Subject: "r", Rol: "reaccion", Audiencia: auth.AudienciaInterno}, nil
	case tokenCotiz:
		return &auth.Claims{Subject: "r", Rol: "cotizacion", Audiencia: auth.AudienciaInterno}, nil
	case tokenEjec:
		return &auth.Claims{Subject: "r", Rol: "ejecutivo", Audiencia: auth.AudienciaInterno}, nil
	case tokenSinTen:
		return &auth.Claims{Subject: "c", Rol: "cliente", Audiencia: auth.AudienciaCliente}, nil
	case tokenNuevoRol:
		return &auth.Claims{Subject: "r", Rol: "rol_nuevo", Audiencia: auth.AudienciaInterno}, nil
	case tokenRolListaAudCliente:
		return &auth.Claims{Subject: "r", Rol: "administrador", Audiencia: auth.AudienciaCliente}, nil
	case tokenOtra:
		return &auth.Claims{Subject: "r", Rol: "x", TenantID: clienteA}, nil
	}
	if rol, ok := strings.CutPrefix(t, "rol-interno:"); ok { // token interno con el rol dado
		return &auth.Claims{Subject: "r", Rol: rol, Audiencia: auth.AudienciaInterno}, nil
	}
	return nil, errors.New("inválido")
}

func posicion(lat float64, rumbo, velocidad *float64) Posicion {
	t := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	return Posicion{
		PosicionNormalizada: ingest.PosicionNormalizada{
			Fuente: "motive", Objeto: "unidad", VehicleID: "veh-secreto", Lat: lat, Lon: -20.25,
			LocatedAt: t, ReceivedAt: t.Add(5 * time.Second), Rumbo: rumbo, Velocidad: velocidad,
			Payload: json.RawMessage(`{"crudo":"payload-secreto"}`), DedupKey: "dk",
		},
		GPSID: strptr("gps-secreto"),
	}
}

func strptr(s string) *string { return &s }

func nuevoServidor(v viajesFalso, p posicionesFalso) http.Handler {
	mux := http.NewServeMux()
	nuevaLectura(v, p, new(atomic.Uint64), nil).Routes(mux, autenticadorFalso{})
	return mux
}

func pedir(h http.Handler, id, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, "/api/v1/viajes/"+id+"/posiciones", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func enCursoA(unidades ...string) UnidadViaje {
	return UnidadViaje{ViajeID: viajeA, ClienteID: clienteA, Estado: "EN_TRANSITO", UnidadesIDs: unidades}
}

func TestLecturaPosiciones(t *testing.T) {
	cero := 0.0
	v90 := 90.0
	casos := []struct {
		nombre   string
		viajes   viajesFalso
		pos      posicionesFalso
		id       string
		token    string
		status   int
		unidades []string
	}{
		{"viaje inexistente es 404", viajesFalso{}, nil, viajeA, tokenOK, 404, nil},
		{"id que no es uuid es 404", viajesFalso{}, nil, "no-uuid", tokenOK, 404, nil},
		{"viaje no en curso es 200 vacío", viajesFalso{viajes: map[string]UnidadViaje{
			viajeA: {ViajeID: viajeA, Estado: "ASIGNADO", UnidadesIDs: []string{unidad1}}}},
			posicionesFalso{unidad1: posicion(1, nil, nil)}, viajeA, tokenOK, 200, nil},
		{"lista unidades en el orden de la escolta", viajesFalso{
			viajes:  map[string]UnidadViaje{viajeA: enCursoA(unidad2, unidad1)},
			enCurso: map[string]UnidadViaje{unidad1: enCursoA(), unidad2: enCursoA()}},
			posicionesFalso{unidad1: posicion(1, &cero, &v90), unidad2: posicion(2, nil, nil)},
			viajeA, tokenOK, 200, []string{unidad2, unidad1}},
		{"unidad sin posición se omite", viajesFalso{
			viajes:  map[string]UnidadViaje{viajeA: enCursoA(unidad1, unidad2)},
			enCurso: map[string]UnidadViaje{unidad1: enCursoA(), unidad2: enCursoA()}},
			posicionesFalso{unidad1: posicion(1, nil, nil)}, viajeA, tokenOK, 200, []string{unidad1}},
		{"unidad cuyo viaje en curso es otro se omite", viajesFalso{
			viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1, unidad3)},
			enCurso: map[string]UnidadViaje{unidad1: enCursoA(),
				unidad3: {ViajeID: viajeB, Estado: "EN_TRANSITO"}}},
			posicionesFalso{unidad1: posicion(1, nil, nil), unidad3: posicion(3, nil, nil)},
			viajeA, tokenOK, 200, []string{unidad1}},
		{"sin token es 401", viajesFalso{}, nil, viajeA, "", 401, nil},
		{"token inválido es 401", viajesFalso{}, nil, viajeA, "basura", 401, nil},
		{"cliente dueño es 403", viajesFalso{
			viajes:  map[string]UnidadViaje{viajeA: enCursoA(unidad1)},
			enCurso: map[string]UnidadViaje{unidad1: enCursoA()}},
			posicionesFalso{unidad1: posicion(1, nil, nil)}, viajeA, tokenCli, 403, nil},
		{"cliente ajeno es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}},
			posicionesFalso{unidad1: posicion(1, nil, nil)}, viajeA, tokenAjeno, 403, nil},
		{"cliente con viaje inexistente es 403", viajesFalso{}, nil, viajeA, tokenCli, 403, nil},
		{"cliente con id que no es uuid es 403", viajesFalso{}, nil, "no-uuid", tokenCli, 403, nil},
		{"rol de la lista con audiencia Cliente es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}}, nil, viajeA, tokenRolListaAudCliente, 403, nil},
		{"reaccion es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}}, nil, viajeA, tokenReaccion, 403, nil},
		{"cotizacion es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}}, nil, viajeA, tokenCotiz, 403, nil},
		{"ejecutivo es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}}, nil, viajeA, tokenEjec, 403, nil},
		{"rol interno no listado es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}}, nil, viajeA, tokenNuevoRol, 403, nil},
		{"cliente sin tenant es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: {ViajeID: viajeA, Estado: "EN_TRANSITO"}}}, nil, viajeA, tokenSinTen, 403, nil},
		{"otra audiencia es 403", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}}, nil, viajeA, tokenOtra, 403, nil},
		{"error de lectura es 500 genérico", viajesFalso{err: errors.New("pgx: conexión a host-secreto")}, nil, viajeA, tokenOK, 500, nil},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			w := pedir(nuevoServidor(c.viajes, c.pos), c.id, c.token)
			if w.Code != c.status {
				t.Fatalf("status = %d, se esperaba %d: %s", w.Code, c.status, w.Body)
			}
			cuerpo := w.Body.String()
			for _, prohibido := range []string{"vehicle_id", "gps_id", "payload", "veh-secreto", "gps-secreto", "payload-secreto", "host-secreto"} {
				if strings.Contains(cuerpo, prohibido) {
					t.Fatalf("la respuesta expone %q: %s", prohibido, cuerpo)
				}
			}
			if c.status != 200 {
				return
			}
			var res struct {
				ViajeID    string `json:"viaje_id"`
				Posiciones []struct {
					UnidadID string `json:"unidad_id"`
				} `json:"posiciones"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
				t.Fatal(err)
			}
			if res.ViajeID != viajeA || !strings.Contains(cuerpo, `"posiciones":[`) {
				t.Fatalf("cuerpo inesperado: %s", cuerpo)
			}
			var got []string
			for _, p := range res.Posiciones {
				got = append(got, p.UnidadID)
			}
			if strings.Join(got, ",") != strings.Join(c.unidades, ",") {
				t.Fatalf("unidades = %v, se esperaba %v", got, c.unidades)
			}
		})
	}
}

// La audiencia Cliente recibe el mismo 403 Prohibido que un rol interno sin facultad,
// exista o no el viaje, y no se consulta nada.
func TestLecturaClienteProhibidoSinConsultar(t *testing.T) {
	existe := pedir(nuevoServidor(viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1)}}, posicionesFalso{unidad1: posicion(1, nil, nil)}), viajeA, tokenCli)
	noExiste := pedir(nuevoServidor(viajesFalso{err: errors.New("no debe consultarse")}, nil), viajeA, tokenCli)
	if existe.Code != 403 || noExiste.Code != 403 || existe.Body.String() != noExiste.Body.String() {
		t.Fatalf("existe=%d %s, noExiste=%d %s", existe.Code, existe.Body, noExiste.Code, noExiste.Body)
	}
	if !strings.Contains(existe.Body.String(), `"codigo":"prohibido"`) || strings.Contains(existe.Body.String(), `"posiciones"`) {
		t.Fatalf("cuerpo inesperado: %s", existe.Body)
	}
}

// Rumbo y velocidad en 0 son valores reales (no ausencia); sin dato salen null.
func TestLecturaCeroEsValor(t *testing.T) {
	cero := 0.0
	h := nuevoServidor(
		viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA(unidad1, unidad2)},
			enCurso: map[string]UnidadViaje{unidad1: enCursoA(), unidad2: enCursoA()}},
		posicionesFalso{unidad1: posicion(1, &cero, &cero), unidad2: posicion(2, nil, nil)})
	var res struct {
		Posiciones []map[string]any `json:"posiciones"`
	}
	if err := json.Unmarshal(pedir(h, viajeA, tokenOK).Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if r, ok := res.Posiciones[0]["rumbo"]; !ok || r != 0.0 {
		t.Fatalf("rumbo 0 debe serializarse como 0, fue %v", r)
	}
	if v, ok := res.Posiciones[0]["velocidad"]; !ok || v != 0.0 {
		t.Fatalf("velocidad 0 debe serializarse como 0, fue %v", v)
	}
	if v := res.Posiciones[1]["rumbo"]; v != nil {
		t.Fatalf("rumbo ausente debe ser null, fue %v", v)
	}
	if res.Posiciones[0]["fuente"] != "motive" || res.Posiciones[0]["objeto"] != "unidad" {
		t.Fatalf("fuente/objeto inesperados: %v", res.Posiciones[0])
	}
}

// Sin autenticador la ruta no se monta: nunca queda abierta.
func TestLecturaSinAutenticadorNoMontaRuta(t *testing.T) {
	mux := http.NewServeMux()
	nuevaLectura(viajesFalso{}, posicionesFalso{}, new(atomic.Uint64), nil).Routes(mux, nil)
	if w := pedir(mux, viajeA, tokenOK); w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, se esperaba 404 (ruta no montada)", w.Code)
	}
}
