package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Key sintética: solo sirve para comprobar que nunca se filtra.
const keyPrueba = "KEY-SINTETICA-NO-REAL-0001"

func paginaJSON(desde, n, pagina, total int) string {
	var vs []string
	for i := 0; i < n; i++ {
		vs = append(vs, fmt.Sprintf(`{"vehicle": {"id": %d, "number": "N-%d", "vin": "V-%d",
			"current_location": {"lat": 10.5, "lon": -20.25, "located_at": "2026-12-01T10:00:00Z"}}}`,
			900000+desde+i, desde+i, desde+i))
	}
	return fmt.Sprintf(`{"vehicles": [%s], "pagination": {"per_page": 100, "page_no": %d, "total": %d}}`,
		strings.Join(vs, ","), pagina, total)
}

func TestClienteMotive_PaginaHastaTotal(t *testing.T) {
	var llamadas atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		llamadas.Add(1)
		if r.URL.Path != "/v3/vehicle_locations" || r.URL.Query().Get("per_page") != "100" {
			t.Errorf("solicitud inesperada: %s", r.URL)
		}
		if r.Header.Get("X-API-Key") != keyPrueba {
			t.Errorf("falta la cabecera X-API-Key")
		}
		switch r.URL.Query().Get("page_no") {
		case "1":
			fmt.Fprint(w, paginaJSON(0, 100, 1, 130))
		case "2":
			fmt.Fprint(w, paginaJSON(100, 30, 2, 130))
		default:
			t.Errorf("no debía pedir page_no=%s", r.URL.Query().Get("page_no"))
		}
	}))
	defer srv.Close()

	c, err := NuevoClienteMotive(keyPrueba, srv.URL+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	pos, _, err := c.Posiciones(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(pos) != 130 || llamadas.Load() != 2 {
		t.Fatalf("posiciones=%d llamadas=%d, quería 130 y 2", len(pos), llamadas.Load())
	}
}

func TestClienteMotive_PaginaVaciaTermina(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page_no") == "1" {
			// total=0: solo la página vacía puede cortar.
			fmt.Fprint(w, paginaJSON(0, 2, 1, 0))
			return
		}
		fmt.Fprint(w, `{"vehicles": [], "pagination": {"per_page": 100, "page_no": 2, "total": 0}}`)
	}))
	defer srv.Close()

	c, _ := NuevoClienteMotive(keyPrueba, srv.URL, nil)
	pos, _, err := c.Posiciones(context.Background())
	if err != nil || len(pos) != 2 {
		t.Fatalf("posiciones=%d err=%v, quería 2 sin error", len(pos), err)
	}
}

func TestClienteMotive_ErrorHTTPNoFiltraKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Un servidor que devuelve la key en el cuerpo y en cabeceras: no debe llegar al error.
		w.Header().Set("X-Eco", r.Header.Get("X-API-Key"))
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, "clave inválida: "+r.Header.Get("X-API-Key"))
	}))
	defer srv.Close()

	c, _ := NuevoClienteMotive(keyPrueba, srv.URL, nil)
	_, _, err := c.Posiciones(context.Background())
	if err == nil {
		t.Fatal("quería error por 401")
	}
	if strings.Contains(err.Error(), keyPrueba) || !strings.Contains(err.Error(), "401") {
		t.Fatalf("el error debe llevar el código y no la key: %v", err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %s", c, c, c), keyPrueba) {
		t.Fatal("la representación textual del cliente filtra la key")
	}
}

func TestClienteMotive_ErrorDeRedNoFiltraKeyNiURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
	}))
	defer srv.Close()

	c, _ := NuevoClienteMotive(keyPrueba, srv.URL, &http.Client{Timeout: 20 * time.Millisecond})
	_, _, err := c.Posiciones(context.Background())
	if err == nil {
		t.Fatal("quería error por timeout")
	}
	if strings.Contains(err.Error(), keyPrueba) || strings.Contains(err.Error(), srv.URL) {
		t.Fatalf("el error filtra key o URL: %v", err)
	}
}

func TestClienteMotive_JSONInvalidoYTopeDePaginas(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "no es json")
	}))
	defer srv.Close()
	c, _ := NuevoClienteMotive(keyPrueba, srv.URL, nil)
	if _, _, err := c.Posiciones(context.Background()); err == nil || strings.Contains(err.Error(), keyPrueba) {
		t.Fatalf("quería error de parseo sin key: %v", err)
	}

	// Paginación que nunca agota ni trae total: el tope defensivo corta.
	var n atomic.Int32
	inf := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		fmt.Fprint(w, paginaJSON(0, 1, 1, 0))
	}))
	defer inf.Close()
	c, _ = NuevoClienteMotive(keyPrueba, inf.URL, nil)
	if _, _, err := c.Posiciones(context.Background()); err == nil || n.Load() != maxPaginas {
		t.Fatalf("quería error tras %d páginas, hubo %d llamadas, err=%v", maxPaginas, n.Load(), err)
	}
}

func TestNuevoClienteMotive_Validaciones(t *testing.T) {
	for _, tc := range []struct{ key, base string }{{"", ""}, {"  ", ""}, {keyPrueba, "ftp://x"}, {keyPrueba, "no-url"}} {
		if _, err := NuevoClienteMotive(tc.key, tc.base, nil); err == nil {
			t.Errorf("(%q,%q) debía fallar", tc.key, tc.base)
		}
	}
	c, err := NuevoClienteMotive(keyPrueba, "", nil)
	if err != nil || c.base != BaseURLMotive {
		t.Fatalf("default de base: %v %v", c, err)
	}
}

// Una página con un vehículo inválido no descarta lo acumulado de la página
// anterior, y los omitidos cuentan para pagination.total (no pide página de más).
func TestClienteMotive_VehiculoInvalidoNoDescartaAcumulado(t *testing.T) {
	var llamadas atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		llamadas.Add(1)
		switch r.URL.Query().Get("page_no") {
		case "1":
			fmt.Fprint(w, paginaJSON(0, 100, 1, 102))
		case "2":
			fmt.Fprint(w, `{"vehicles": [{"vehicle": {"id": 1}}, {"vehicle": {"id": 2, "current_location": {"lat": 95, "lon": 1, "located_at": "2026-12-01T10:00:00Z"}}}],
				"pagination": {"per_page": 100, "page_no": 2, "total": 102}}`)
		default:
			t.Errorf("no debía pedir page_no=%s", r.URL.Query().Get("page_no"))
		}
	}))
	defer srv.Close()

	c, _ := NuevoClienteMotive(keyPrueba, srv.URL, nil)
	pos, om, err := c.Posiciones(context.Background())
	if err != nil || len(pos) != 100 || om.Total() != 2 || llamadas.Load() != 2 {
		t.Fatalf("posiciones=%d omitidas=%+v llamadas=%d err=%v", len(pos), om, llamadas.Load(), err)
	}
}

// Una página vacía antes de cubrir pagination.total es paginación incompleta: se
// devuelve lo leído junto con el error, para que el ciclo no cuente como exitoso.
func TestClienteMotive_PaginaVaciaAntesDelTotalEsIncompleta(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page_no") == "1" {
			fmt.Fprint(w, paginaJSON(0, 100, 1, 130))
			return
		}
		fmt.Fprint(w, `{"vehicles": [], "pagination": {"per_page": 100, "page_no": 2, "total": 130}}`)
	}))
	defer srv.Close()

	c, _ := NuevoClienteMotive(keyPrueba, srv.URL, nil)
	pos, _, err := c.Posiciones(context.Background())
	if !errors.Is(err, ErrPaginacionIncompleta) || len(pos) != 100 {
		t.Fatalf("posiciones=%d err=%v, quería 100 y ErrPaginacionIncompleta", len(pos), err)
	}
}
