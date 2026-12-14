package procesamiento

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"
)

// IntervaloPurga es cada cuánto se purga la serie cruda (DEC-159 #9).
const IntervaloPurga = 24 * time.Hour

// Purga es el worker que aplica la retención de la serie cruda de posiciones.
// Con varias réplicas todas purgan: es idempotente (DELETE por corte), sin lock.
type Purga struct {
	// Purgar borra lo vencido y devuelve cuántas filas eliminó (Almacen.PurgarPosiciones).
	Purgar func(ctx context.Context) (int64, error)
	// Esperar bloquea hasta que pase d o se cancele ctx. nil usa un temporizador real.
	Esperar func(ctx context.Context, d time.Duration) error

	log       *slog.Logger
	corriendo atomic.Bool
}

// NuevaPurga arma el worker. El intervalo es IntervaloPurga (sin configuración).
func NuevaPurga(purgar func(context.Context) (int64, error), log *slog.Logger) (*Purga, error) {
	if purgar == nil {
		return nil, errors.New("procesamiento: purga requiere la función de purga")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Purga{Purgar: purgar, log: log}, nil
}

// Name implementa worker.Worker.
func (p *Purga) Name() string { return "purga-posiciones" }

// Ready implementa worker.Worker: sano si corre. Un fallo de purga no lo tumba
// (se ve en logs): no debe sacar al servicio de rotación.
func (p *Purga) Ready(context.Context) error {
	if !p.corriendo.Load() {
		return errors.New("purga no iniciada")
	}
	return nil
}

// Run implementa worker.Worker: una purga al arrancar y luego una por intervalo,
// hasta cancelar ctx. Un error de purga se registra y el bucle sigue.
func (p *Purga) Run(ctx context.Context) error {
	p.corriendo.Store(true)
	defer p.corriendo.Store(false)
	esperar := p.Esperar
	if esperar == nil {
		esperar = esperarReal
	}
	for {
		n, err := p.Purgar(ctx)
		switch {
		case err != nil && ctx.Err() == nil:
			p.log.Warn("purga de posiciones: falló", slog.Any("error", err))
		case err == nil:
			p.log.Info("purga de posiciones", slog.Int64("borradas", n))
		}
		if err := esperar(ctx, IntervaloPurga); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}
