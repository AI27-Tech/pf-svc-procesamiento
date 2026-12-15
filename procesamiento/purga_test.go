package procesamiento

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestPurgaCorreAlArrancarYEnCadaTickYUnErrorNoDetieneElBucle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var llamadas, esperas int
	p, err := NuevaPurga(func(context.Context) (int64, error) {
		llamadas++
		if llamadas == 2 {
			return 0, errors.New("base caída")
		}
		return 5, nil
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	// Cada espera es un tick; tras el tercero se cancela.
	p.Esperar = func(ctx context.Context, d time.Duration) error {
		if d != IntervaloPurga {
			t.Errorf("intervalo = %s, quería %s", d, IntervaloPurga)
		}
		esperas++
		if esperas == 3 {
			cancel()
			return ctx.Err()
		}
		return nil
	}

	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run devolvió %v al cancelar", err)
	}
	// 1 al arrancar + 2 ticks; el segundo falló y el bucle siguió.
	if llamadas != 3 {
		t.Fatalf("purgas = %d, quería 3", llamadas)
	}
}

func TestNuevaPurgaExigeFuncion(t *testing.T) {
	if _, err := NuevaPurga(nil, nil); err == nil {
		t.Fatal("quería error sin función de purga")
	}
}

func TestPurgaReady(t *testing.T) {
	p, _ := NuevaPurga(func(context.Context) (int64, error) { return 0, errors.New("base caída") }, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if p.Ready(context.Background()) == nil {
		t.Fatal("antes de Run no debe estar listo")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	listo := make(chan error, 1)
	p.Esperar = func(ctx context.Context, _ time.Duration) error {
		listo <- p.Ready(ctx) // dentro de Run, tras una purga fallida
		cancel()
		return ctx.Err()
	}
	if err := p.Run(ctx); err != nil {
		t.Fatal(err)
	}
	var err error
	select {
	case err = <-listo:
	case <-time.After(5 * time.Second): // red de seguridad: Run no llamó a Esperar
		t.Fatal("Run no llamó a Esperar tras purgar")
	}
	if err != nil {
		t.Fatalf("un fallo de purga no debe tumbar Ready: %v", err)
	}
	if p.Ready(context.Background()) == nil {
		t.Fatal("tras Run ya no está listo")
	}
}
