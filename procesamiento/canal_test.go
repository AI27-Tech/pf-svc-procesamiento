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

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
)

type relojPrueba struct{ t time.Time }

func (r *relojPrueba) Ahora() time.Time { return r.t }

var t0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func canalDe(t *testing.T, r *relojPrueba) (*Canal, *SondeoExitoso) {
	t.Helper()
	s := &SondeoExitoso{}
	s.Marcar(r.t)
	c, err := NuevoCanal(s, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func estadoDe(t *testing.T, c *Canal) EstadoCanal {
	t.Helper()
	e, err := c.Estado(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// normal -> caído -> normal: `desde` se fija en la primera evaluación que ve la
// falla y no se reinicia en las siguientes (falla si Estado reasigna Desde cada vez).
// Solo una consulta buena lo devuelve a normal.
func TestCanalTransicionDesdeEstable(t *testing.T) {
	r := &relojPrueba{t: t0}
	c, s := canalDe(t, r)
	if e := estadoDe(t, c); e.Caido {
		t.Fatalf("con la última consulta bien debe ser normal: %+v", e)
	}
	s.FijarFallo(true)
	r.t = t0.Add(10 * time.Second)
	e1 := estadoDe(t, c)
	if !e1.Caido || !e1.Desde.Equal(t0.Add(10*time.Second)) {
		t.Fatalf("caído desde la detección: %+v", e1)
	}
	for _, d := range []time.Duration{20 * time.Second, 5 * time.Minute} {
		r.t = t0.Add(d)
		if e := estadoDe(t, c); !e.Caido || !e.Desde.Equal(e1.Desde) {
			t.Fatalf("desde debe conservarse a +%s: %+v", d, e)
		}
	}
	s.FijarFallo(true) // otro ciclo fallido no reinicia nada
	if e := estadoDe(t, c); !e.Desde.Equal(e1.Desde) {
		t.Fatalf("un ciclo fallido más no reinicia desde: %+v", e)
	}
	r.t = t0.Add(6 * time.Minute)
	s.FijarFallo(false)
	if e := estadoDe(t, c); e.Caido || !e.Desde.IsZero() {
		t.Fatalf("una consulta buena lo devuelve a normal: %+v", e)
	}
	s.FijarFallo(true)
	r.t = t0.Add(7 * time.Minute)
	if e := estadoDe(t, c); !e.Caido || !e.Desde.Equal(r.t) {
		t.Fatalf("una caída nueva estrena su propio desde: %+v", e)
	}
}

func TestNuevoCanalRechazaArgumentosNulos(t *testing.T) {
	if _, err := NuevoCanal(nil, &relojPrueba{}, nil); err == nil {
		t.Fatal("sin sondeo debe fallar")
	}
	if _, err := NuevoCanal(&SondeoExitoso{}, nil, nil); err == nil {
		t.Fatal("sin reloj debe fallar")
	}
}

// --- ruta ---

type gpsFalso map[string]bool

func (g gpsFalso) TieneGPSEnlazado(_ context.Context, u string) (bool, error) { return g[u], nil }

type canalFijo struct {
	e   EstadoCanal
	err error
}

func (c canalFijo) Estado(context.Context) (EstadoCanal, error) { return c.e, c.err }

func pedirCanal(h http.Handler, id, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, "/api/v1/viajes/"+id+"/canal", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestRutaCanal(t *testing.T) {
	desde := t0.Add(-3 * time.Minute)
	enCurso := enCursoA(unidad1)
	casos := []struct {
		nombre string
		viajes viajesFalso
		gps    gpsFalso
		canal  EstadoCanal
		id     string
		token  string
		status int
		estado procclient.EstadoCanalSenal
	}{
		{"200 normal", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{}, viajeA, tokenOK, 200, procclient.EstadoCanalSenalNormal},
		{"204 sin ciclo de polling", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{SinCiclo: true}, viajeA, tokenOK, 204, ""},
		{"200 caído con desde", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 200, procclient.EstadoCanalSenalCaido},
		{"204 sin GPS enlazado", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"204 viaje sin escolta", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA()}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"204 no en curso", viajesFalso{viajes: map[string]UnidadViaje{viajeA: {ViajeID: viajeA, Estado: "ASIGNADO", UnidadesIDs: []string{unidad1}}}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"204 la unidad atiende otro viaje", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: {ViajeID: viajeB, Estado: "EN_TRANSITO"}}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"404 viaje no proyectado", viajesFalso{}, gpsFalso{}, EstadoCanal{}, viajeB, tokenOK, 404, ""},
		{"404 id que no es UUID", viajesFalso{}, gpsFalso{}, EstadoCanal{}, "no-es-uuid", tokenOK, 404, ""},
		{"403 cliente", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenCli, 403, ""},
		{"403 rol de la lista con audiencia Cliente", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenRolListaAudCliente, 403, ""},
		{"403 audiencia desconocida", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}}, gpsFalso{}, EstadoCanal{}, viajeA, tokenOtra, 403, ""},
		{"403 reaccion", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}}, gpsFalso{}, EstadoCanal{}, viajeA, tokenReaccion, 403, ""},
		{"403 rol interno nuevo", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}}, gpsFalso{}, EstadoCanal{}, viajeA, tokenNuevoRol, 403, ""},
		{"401 sin token", viajesFalso{}, gpsFalso{}, EstadoCanal{}, viajeA, "", 401, ""},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			mux := http.NewServeMux()
			nuevaLecturaCanal(c.viajes, c.gps, canalFijo{e: c.canal}, new(atomic.Uint64), nil).Routes(mux, autenticadorFalso{})
			w := pedirCanal(mux, c.id, c.token)
			if w.Code != c.status {
				t.Fatalf("status = %d, quería %d: %s", w.Code, c.status, w.Body)
			}
			if c.status == 204 && w.Body.Len() != 0 {
				t.Fatalf("204 sin cuerpo: %q", w.Body)
			}
			if c.status != 200 {
				return
			}
			var got procclient.CanalSenal
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Estado != c.estado {
				t.Fatalf("estado = %q", got.Estado)
			}
			if c.estado == procclient.EstadoCanalSenalCaido && (got.Desde == nil || !got.Desde.Equal(desde)) {
				t.Fatalf("caído sin desde correcto: %v", got.Desde)
			}
			if c.estado == procclient.EstadoCanalSenalNormal && got.Desde != nil {
				t.Fatalf("normal no lleva desde: %v", got.Desde)
			}
		})
	}
}

func TestRutaCanalSinAutenticadorNoMontaNada(t *testing.T) {
	mux := http.NewServeMux()
	nuevaLecturaCanal(viajesFalso{}, gpsFalso{}, canalFijo{}, new(atomic.Uint64), nil).Routes(mux, nil)
	if w := pedirCanal(mux, viajeA, tokenOK); w.Code != 404 {
		t.Fatalf("sin autenticador la ruta no existe: %d", w.Code)
	}
}

// Si Estado falla la ruta responde 500 sin cuerpo con detalle y sin valor anterior
// (DEC-170 #17d); falla si el error se ignora y se responde normal.
func TestRutaCanalErrorDeEstadoEs500(t *testing.T) {
	enCurso := enCursoA(unidad1)
	mux := http.NewServeMux()
	nuevaLecturaCanal(viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}},
		gpsFalso{unidad1: true}, canalFijo{err: errors.New("detalle interno")}, new(atomic.Uint64), nil).Routes(mux, autenticadorFalso{})
	w := pedirCanal(mux, viajeA, tokenOK)
	if w.Code != 500 || strings.Contains(w.Body.String(), "detalle interno") {
		t.Fatalf("500 sin detalle: %d %s", w.Code, w.Body)
	}
}

// Sin consulta a Motive (antes del primer ciclo o sin MOTIVE_API_KEY) el canal
// reporta SinCiclo; cualquier ciclo, bueno o fallido, lo quita (DEC-170 #17c).
func TestCanalSinCicloHastaLaPrimeraConsulta(t *testing.T) {
	c, s := canalDe(t, &relojPrueba{t: t0})
	if e := estadoDe(t, c); !e.SinCiclo || e.Caido {
		t.Fatalf("sin consulta: %+v", e)
	}
	s.FijarFallo(false)
	if e := estadoDe(t, c); e.SinCiclo {
		t.Fatalf("tras una consulta buena: %+v", e)
	}
}
