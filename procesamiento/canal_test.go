package procesamiento

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

type relojPrueba struct{ t time.Time }

func (r *relojPrueba) Ahora() time.Time { return r.t }

type unidadesFalso []string

func (u unidadesFalso) UnidadesEnCurso(context.Context) ([]string, error) { return u, nil }

var t0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

// muestraCanal es una posición vigente recibida en `recibida`; kph>0 es en marcha.
func muestraCanal(recibida time.Time, kph float64) Posicion {
	return Posicion{PosicionNormalizada: ingest.PosicionNormalizada{
		LocatedAt: recibida, ReceivedAt: recibida, Velocidad: &kph,
	}}
}

// canalDe arma un canal con el sondeo en el último ciclo exitoso y N dado.
func canalDe(t *testing.T, r *relojPrueba, n time.Duration, ps posicionesFalso) (*Canal, *SondeoExitoso) {
	t.Helper()
	s := &SondeoExitoso{}
	s.Marcar(r.t)
	ids := make(unidadesFalso, 0, len(ps))
	for id := range ps {
		ids = append(ids, id)
	}
	c, err := nuevoCanal(s, ids, ps, r, n, nil)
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
// Solo un ciclo exitoso lo devuelve a normal.
func TestCanalTransicionDesdeEstable(t *testing.T) {
	r := &relojPrueba{t: t0}
	c, s := canalDe(t, r, 0, nil)
	if e := estadoDe(t, c); e.Caido {
		t.Fatalf("con el último ciclo bien debe ser normal: %+v", e)
	}
	s.MarcarFallo()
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
	s.MarcarFallo() // otro ciclo fallido no reinicia nada
	if e := estadoDe(t, c); !e.Desde.Equal(e1.Desde) {
		t.Fatalf("un ciclo fallido más no reinicia desde: %+v", e)
	}
	r.t = t0.Add(6 * time.Minute)
	s.Marcar(r.t)
	if e := estadoDe(t, c); e.Caido || !e.Desde.IsZero() {
		t.Fatalf("un ciclo exitoso lo devuelve a normal: %+v", e)
	}
	s.MarcarFallo()
	r.t = t0.Add(7 * time.Minute)
	if e := estadoDe(t, c); !e.Caido || !e.Desde.Equal(r.t) {
		t.Fatalf("una caída nueva estrena su propio desde: %+v", e)
	}
}

// Sin ciclos todavía no hay evidencia de falla: normal.
func TestCanalSinCiclosEsNormal(t *testing.T) {
	r := &relojPrueba{t: t0}
	c, err := nuevoCanal(&SondeoExitoso{}, unidadesFalso{unidad1, unidad2},
		posicionesFalso{unidad1: muestraCanal(t0.Add(-time.Hour), 50), unidad2: muestraCanal(t0.Add(-time.Hour), 50)}, r, 60*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if e := estadoDe(t, c); e.Caido {
		t.Fatalf("sin ciclos las muestras viejas no dicen nada del canal: %+v", e)
	}
}

// La segunda señal exige AL MENOS DOS unidades en marcha y que ninguna haya
// reportado en N s (falla si se cuenta con una sola o si se ignora a la que reportó).
func TestCanalSegundaSenal(t *testing.T) {
	viejo := t0.Add(-5 * time.Minute)
	reciente := t0.Add(-10 * time.Second)
	casos := []struct {
		nombre string
		n      time.Duration
		ps     posicionesFalso
		caido  bool
	}{
		{"dos en marcha, ninguna reportó", 60 * time.Second, posicionesFalso{unidad1: muestraCanal(viejo, 50), unidad2: muestraCanal(viejo, 50)}, true},
		{"una sola en marcha no basta", 60 * time.Second, posicionesFalso{unidad1: muestraCanal(viejo, 50)}, false},
		{"una en marcha y otra detenida no basta", 60 * time.Second, posicionesFalso{unidad1: muestraCanal(viejo, 50), unidad2: muestraCanal(viejo, 0)}, false},
		{"dos en marcha, una reportó", 60 * time.Second, posicionesFalso{unidad1: muestraCanal(viejo, 50), unidad2: muestraCanal(reciente, 50)}, false},
		{"N = 0 apaga la señal", 0, posicionesFalso{unidad1: muestraCanal(viejo, 50), unidad2: muestraCanal(viejo, 50)}, false},
		{"tres en marcha, ninguna reportó", 60 * time.Second, posicionesFalso{unidad1: muestraCanal(viejo, 50), unidad2: muestraCanal(viejo, 50), unidad3: muestraCanal(viejo, 50)}, true},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			canal, _ := canalDe(t, &relojPrueba{t: t0}, c.n, c.ps)
			if e := estadoDe(t, canal); e.Caido != c.caido {
				t.Fatalf("caído = %v, quería %v", e.Caido, c.caido)
			}
		})
	}
}

// Caído por silencio: `desde` estable mientras dure y vuelve a normal solo
// cuando una unidad en marcha reporta.
func TestCanalSegundaSenalDesdeYRecuperacion(t *testing.T) {
	r := &relojPrueba{t: t0}
	ps := posicionesFalso{unidad1: muestraCanal(t0.Add(-5*time.Minute), 50), unidad2: muestraCanal(t0.Add(-5*time.Minute), 50)}
	c, _ := canalDe(t, r, 60*time.Second, ps)
	e1 := estadoDe(t, c)
	if !e1.Caido {
		t.Fatal("debía caer por silencio")
	}
	r.t = t0.Add(30 * time.Second)
	if e := estadoDe(t, c); !e.Caido || !e.Desde.Equal(e1.Desde) {
		t.Fatalf("desde estable: %+v vs %+v", e, e1)
	}
	ps[unidad1] = muestraCanal(r.t, 50) // una unidad en marcha reporta
	if e := estadoDe(t, c); e.Caido {
		t.Fatalf("con un reporte vuelve a normal: %+v", e)
	}
}

// El ciclo fallido manda aunque la segunda señal diga lo contrario.
func TestCanalCicloFallidoConSegundaSenalApagada(t *testing.T) {
	c, s := canalDe(t, &relojPrueba{t: t0}, 0, nil)
	s.MarcarFallo()
	if e := estadoDe(t, c); !e.Caido {
		t.Fatal("el ciclo fallido basta con N = 0")
	}
}

func TestNuevoCanalRechazaSilencioNegativo(t *testing.T) {
	if _, err := nuevoCanal(&SondeoExitoso{}, unidadesFalso{}, posicionesFalso{}, &relojPrueba{}, -time.Second, nil); err == nil {
		t.Fatal("N negativo debe fallar")
	}
}

// --- ruta ---

type gpsFalso map[string]bool

func (g gpsFalso) TieneGPSEnlazado(_ context.Context, u string) (bool, error) { return g[u], nil }

type canalFijo struct{ e EstadoCanal }

func (c canalFijo) Estado(context.Context) (EstadoCanal, error) { return c.e, nil }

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
		{"200 caído con desde", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 200, procclient.EstadoCanalSenalCaido},
		{"204 sin GPS enlazado", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"204 viaje sin escolta", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCursoA()}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"204 no en curso", viajesFalso{viajes: map[string]UnidadViaje{viajeA: {ViajeID: viajeA, Estado: "ASIGNADO", UnidadesIDs: []string{unidad1}}}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"204 la unidad atiende otro viaje", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: {ViajeID: viajeB, Estado: "EN_TRANSITO"}}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenOK, 204, ""},
		{"404 viaje no proyectado", viajesFalso{}, gpsFalso{}, EstadoCanal{}, viajeB, tokenOK, 404, ""},
		{"404 id que no es UUID", viajesFalso{}, gpsFalso{}, EstadoCanal{}, "no-es-uuid", tokenOK, 404, ""},
		{"403 cliente", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}, enCurso: map[string]UnidadViaje{unidad1: enCurso}}, gpsFalso{unidad1: true}, EstadoCanal{Caido: true, Desde: desde}, viajeA, tokenCli, 403, ""},
		{"403 audiencia desconocida", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}}, gpsFalso{}, EstadoCanal{}, viajeA, tokenOtra, 403, ""},
		{"403 reaccion", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}}, gpsFalso{}, EstadoCanal{}, viajeA, tokenReaccion, 403, ""},
		{"403 rol interno nuevo", viajesFalso{viajes: map[string]UnidadViaje{viajeA: enCurso}}, gpsFalso{}, EstadoCanal{}, viajeA, tokenNuevoRol, 403, ""},
		{"401 sin token", viajesFalso{}, gpsFalso{}, EstadoCanal{}, viajeA, "", 401, ""},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			mux := http.NewServeMux()
			nuevaLecturaCanal(c.viajes, c.gps, canalFijo{c.canal}, nil).Routes(mux, autenticadorFalso{})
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
	nuevaLecturaCanal(viajesFalso{}, gpsFalso{}, canalFijo{}, nil).Routes(mux, nil)
	if w := pedirCanal(mux, viajeA, tokenOK); w.Code != 404 {
		t.Fatalf("sin autenticador la ruta no existe: %d", w.Code)
	}
}
