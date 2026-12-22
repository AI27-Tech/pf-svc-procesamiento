package main

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-pkg-platform-go/server"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

func componer(t *testing.T, logger *slog.Logger) (*procesamiento.Detector, *procesamiento.Polling) {
	t.Helper()
	pool := &pgxpool.Pool{} // sin conexión: solo se comprueba el cableado
	reloj := procesamiento.RelojFunc(func() time.Time { return time.Now().UTC() })
	version := new(atomic.Uint64)
	d, p, _, err := armarSinSenal(pool, procesamiento.NuevaProyeccionAsignacion(pool, version), procesamiento.NuevoAlmacen(pool, reloj),
		procesamiento.NuevaProyeccionEnlace(pool, version), reloj, version, logger)
	if err != nil {
		t.Fatal(err)
	}
	return d, p
}

// Polling y detector deben compartir el MISMO SondeoExitoso: si no, el detector
// queda inerte para siempre en producción (falla si se quita polling.Sondeo = sondeo).
func TestArmarSinSenalComparteElSondeo(t *testing.T) {
	t.Setenv(envMotiveKey, "clave-sintetica")
	d, p := componer(t, slog.New(slog.DiscardHandler))
	if p == nil || p.Sondeo == nil || procesamiento.FuenteSondeo(p.Sondeo) != d.Sondeo() {
		t.Fatal("el polling y el detector no comparten el mismo SondeoExitoso")
	}
}

// El detector debe recibir el canal: sin él no se suprime nada.
func TestArmarSinSenalCableaElCanal(t *testing.T) {
	t.Setenv(envMotiveKey, "clave-sintetica")
	d, _ := componer(t, slog.New(slog.DiscardHandler))
	if d.Canal == nil {
		t.Fatal("el detector no tiene canal")
	}
}

func TestArmarSinSenalSinKeyAvisaQueElDetectorQuedaInerte(t *testing.T) {
	t.Setenv(envMotiveKey, "")
	var buf bytes.Buffer
	d, p := componer(t, slog.New(slog.NewJSONHandler(&buf, nil)))
	if d == nil || p != nil {
		t.Fatalf("sin key: detector=%v polling=%v", d, p)
	}
	if !strings.Contains(buf.String(), `"level":"WARN"`) || !strings.Contains(buf.String(), "no evaluará nunca") {
		t.Fatalf("falta el Warn de detector inerte: %s", buf.String())
	}
}

// falso es un worker de relleno: solo responde Name (el resto entra en pánico si se usa).
type falso struct {
	worker.Worker
	nombre string
}

func (f falso) Name() string { return f.nombre }

func nombres(ws []worker.Worker) []string {
	n := make([]string, len(ws))
	for i, w := range ws {
		n[i] = w.Name()
	}
	return n
}

// La purga debe ir en el grupo de workers: sin ella la serie cruda crece sin límite.
// Busca por nombre: no fija el orden ni el total.
func TestWorkersDeTrackingIncluyeLaPurga(t *testing.T) {
	purga, err := procesamiento.NuevaPurga(func(context.Context) (int64, error) { return 0, nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, polling := range []*procesamiento.Polling{nil, {}} {
		ws := workersDeTracking(falso{nombre: "consumidor"}, &procesamiento.Detector{}, falso{nombre: "relay"}, purga, polling)
		if !slices.Contains(nombres(ws), "purga-posiciones") {
			t.Fatalf("la purga no está en los workers (polling nil=%v): %v", polling == nil, nombres(ws))
		}
		if hay := slices.Contains(nombres(ws), "motive-polling"); hay != (polling != nil) {
			t.Fatalf("polling nil=%v pero motive-polling presente=%v: %v", polling == nil, hay, nombres(ws))
		}
	}
}

// Sin DB ni bus tracking arranca standalone; con NATS por defecto el bus se
// reconoce por NATS_URL, y con aws o memory por el propio BUS_DRIVER (Abrir valida el
// resto). Un BUS_DRIVER con espacios cuenta igual que sin ellos.
func TestBusConfigurado(t *testing.T) {
	casos := map[string]struct {
		env  map[string]string
		want bool
	}{
		"nada (standalone)":         {map[string]string{}, false},
		"NATS_URL sin driver":       {map[string]string{"NATS_URL": "nats://x"}, true},
		"driver nats sin NATS_URL":  {map[string]string{"BUS_DRIVER": "nats"}, false},
		"driver nats con NATS_URL":  {map[string]string{"BUS_DRIVER": "nats", "NATS_URL": "nats://x"}, true},
		"aws sin NATS_URL":          {map[string]string{"BUS_DRIVER": "aws"}, true},
		"memory":                    {map[string]string{"BUS_DRIVER": "memory"}, true},
		"aws con espacios":          {map[string]string{"BUS_DRIVER": " aws "}, true},
		"nats con espacios sin URL": {map[string]string{"BUS_DRIVER": " nats "}, false},
	}
	for nombre, c := range casos {
		t.Run(nombre, func(t *testing.T) {
			if got := busConfigurado(func(k string) string { return c.env[k] }); got != c.want {
				t.Errorf("busConfigurado = %v, se esperaba %v", got, c.want)
			}
		})
	}
}

// abrirBus entrega el bus durable (Publisher y Subscriber) y nunca el Broadcaster:
// tracking no difunde, y con aws por eso no pide Redis.
func TestAbrirBusEsSoloDurable(t *testing.T) {
	p, cerrar, err := abrirBus(context.Background(), func(k string) string {
		return map[string]string{"BUS_DRIVER": "memory"}[k]
	})
	if err != nil {
		t.Fatalf("abrirBus: %v", err)
	}
	defer cerrar()
	if p.Publisher == nil || p.Subscriber == nil {
		t.Error("faltan el Publisher o el Subscriber")
	}
	if p.Broadcaster != nil {
		t.Error("tracking no difunde: el Broadcaster debe ser nil")
	}
}

func TestAbrirBusAWSNoPideRedisPeroListaLoDemas(t *testing.T) {
	_, _, err := abrirBus(context.Background(), func(k string) string {
		return map[string]string{"BUS_DRIVER": "aws"}[k]
	})
	if err == nil {
		t.Fatal("aws sin configuración debió fallar")
	}
	if strings.Contains(err.Error(), "REDIS_URL") {
		t.Errorf("tracking no usa Redis y no debe pedirla: %v", err)
	}
	for _, v := range []string{"BUS_AWS_COLAS", "BUS_AWS_TEMA_AMPLIA", "BUS_AWS_TEMA_RESTRINGIDA"} {
		if !strings.Contains(err.Error(), v) {
			t.Errorf("el error no menciona %s: %v", v, err)
		}
	}
}

// Una NATS_URL mal formada (aquí, con comillas en la clave, que url.Parse cita escapadas)
// no debe volver en el error de arranque: el log de arranque lo escribe.
func TestAbrirBusNATSMalFormadaNoFiltraLaClave(t *testing.T) {
	_, _, err := abrirBus(context.Background(), func(k string) string {
		return map[string]string{"NATS_URL": `nats://usr:S3"CRETO@host name:1`}[k]
	})
	if err == nil {
		t.Fatal("una URL mal formada debió fallar")
	}
	for _, frag := range []string{"CRETO", "usr:", "@host"} {
		if strings.Contains(err.Error(), frag) {
			t.Errorf("el error repite parte de la URL (%q): %v", frag, err)
		}
	}
}

// La lectura de flota (DEC-179) es interna: solo la llama bff. Aquí se comprueba
// lo que este binario controla: sin JWKS_URL la ruta no se monta, y con JWKS_URL
// exige JWT. Que además no salga por el gateway público es de la infraestructura.
func TestMontarLecturaFlotaNuncaQuedaAbierta(t *testing.T) {
	const ruta = "/api/v1/flota/estado-vivo?alcance=todos"
	montar := func(jwks string) http.Handler {
		srv := server.New(":0")
		pool := &pgxpool.Pool{}
		reloj := procesamiento.RelojFunc(func() time.Time { return time.Now().UTC() })
		version := new(atomic.Uint64)
		proy := procesamiento.NuevaProyeccionAsignacion(pool, version)
		almacen := procesamiento.NuevoAlmacen(pool, reloj)
		_, _, canal, err := armarSinSenal(pool, proy, almacen, procesamiento.NuevaProyeccionEnlace(pool, version), reloj, version, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		lectura := procesamiento.NuevaLectura(proy, almacen, version, nil)
		lc := procesamiento.NuevaLecturaCanal(proy, almacen, canal, version, nil)
		flota := procesamiento.NuevaLecturaFlota(proy, lectura, lc, canal, reloj, nil)
		if err := montarLectura(srv, lectura, procesamiento.NuevaLecturaSinEnlazar(almacen, nil), lc, flota, jwks, slog.Default()); err != nil {
			t.Fatal(err)
		}
		return srv.Mux()
	}
	pedir := func(h http.Handler) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, ruta, nil))
		return w.Code
	}
	if got := pedir(montar("")); got != http.StatusNotFound {
		t.Fatalf("sin JWKS_URL: status = %d, se esperaba 404 (no montada)", got)
	}
	t.Setenv(envAudiencia, "tracking")
	if got := pedir(montar("https://jwks.invalid/keys")); got != http.StatusUnauthorized {
		t.Fatalf("con JWKS_URL y sin token: status = %d, se esperaba 401", got)
	}
}
