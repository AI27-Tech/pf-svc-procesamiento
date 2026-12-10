package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

func componer(t *testing.T, logger *slog.Logger) (*procesamiento.Detector, *procesamiento.Polling) {
	t.Helper()
	pool := &pgxpool.Pool{} // sin conexión: solo se comprueba el cableado
	reloj := procesamiento.RelojFunc(func() time.Time { return time.Now().UTC() })
	d, p, _, err := armarSinSenal(pool, procesamiento.NuevaProyeccionAsignacion(pool), procesamiento.NuevoAlmacen(pool, reloj),
		procesamiento.NuevaProyeccionEnlace(pool), reloj, logger)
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

// El detector debe recibir el canal (sin él no se suprime nada) y CANAL_SILENCIO
// inválido o negativo debe fallar el arranque.
func TestArmarSinSenalCableaElCanal(t *testing.T) {
	t.Setenv(envMotiveKey, "clave-sintetica")
	d, _ := componer(t, slog.New(slog.DiscardHandler))
	if d.Canal == nil {
		t.Fatal("el detector no tiene canal")
	}
	for _, v := range []string{"abc", "-5s"} {
		t.Setenv(envCanalSilencio, v)
		pool := &pgxpool.Pool{}
		reloj := procesamiento.RelojFunc(func() time.Time { return time.Now().UTC() })
		if _, _, _, err := armarSinSenal(pool, procesamiento.NuevaProyeccionAsignacion(pool), procesamiento.NuevoAlmacen(pool, reloj),
			procesamiento.NuevaProyeccionEnlace(pool), reloj, slog.New(slog.DiscardHandler)); err == nil {
			t.Fatalf("%s=%q debía fallar", envCanalSilencio, v)
		}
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
