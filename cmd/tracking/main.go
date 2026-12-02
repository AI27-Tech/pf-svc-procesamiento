// Command tracking es el arranque STANDALONE del desplegable tracking (I5):
// compila y arranca solo, sirviendo /health y /ready, sin DB, sin bus y sin
// workers. Los módulos ingest y procesamiento ya tienen lógica y persistencia,
// pero este PR no los cablea al arranque: no hay DSN, recepción ni consumidores
// todavía (DEC-159).
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/AI27-Tech/pf-pkg-platform-go/config"
	"github.com/AI27-Tech/pf-pkg-platform-go/observability"
	"github.com/AI27-Tech/pf-pkg-platform-go/server"
)

func main() {
	if err := run(); err != nil {
		slog.Error("tracking terminó con error", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()

	// Standalone no requiere ninguna variable: config.Load sin requeridas da
	// defaults de HTTP_ADDR.
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	logger.Info("arrancando tracking (standalone)", slog.String("service", cfg.ServiceName))

	shutdownOtel, err := observability.Init(ctx, observability.Config{
		ServiceName: cfg.ServiceName,
		ExporterURL: cfg.OtelExporterURL,
	})
	if err != nil {
		logger.Warn("observabilidad no inicializada", slog.Any("error", err))
	} else {
		defer func() { _ = shutdownOtel(context.Background()) }()
	}

	// Sin módulos de dominio cableados todavía: la normalización y la
	// persistencia se prueban por paquete; el arranque solo sirve health.
	srv := server.New(cfg.HTTPAddr, server.WithLogger(logger))

	// Standalone no consume nada, así que no hay proyecciones que converger:
	// marca ready de inmediato.
	srv.MarkReady()
	return srv.Start(ctx)
}
