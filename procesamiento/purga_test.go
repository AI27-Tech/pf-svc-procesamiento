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
