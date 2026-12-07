// Command migrate es el BOOTSTRAP de base de datos del desplegable `tracking`
// (DEC-159, DT-33). Corre UNA vez en el despliegue, con credencial
// administrativa, ANTES de que arranque `cmd/tracking`. Crea el esquema
// `procesamiento`, el rol `op_procesamiento` y sus grants aplicando las
// migraciones embebidas del módulo. Es idempotente: reaplicar deja el mismo
// estado.
//
// Por qué un binario aparte y no dentro de cmd/tracking (DEC-096): el 0001 hace
// CREATE SCHEMA / CREATE ROLE, privilegio que el pool de app del rol
// op_procesamiento no tiene ni debe tener. Este binario confina la credencial
// administrativa al paso de despliegue y termina. Mismo patrón que cmd/migrate
// de pf-svc-mensajeria y de core.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/AI27-Tech/pf-pkg-platform-go/migrate"
	"github.com/jackc/pgx/v5"

	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
)

// envDBAdmin es la credencial ADMINISTRATIVA del bootstrap: un rol con permiso
// de CREATE SCHEMA y CREATE ROLE. No es el rol de app op_procesamiento que el
// servicio abre como pool.
const envDBAdmin = "DB_ADMIN_URL"

func main() {
	if err := run(context.Background(), os.Getenv(envDBAdmin)); err != nil {
		slog.Error("migrate (bootstrap de procesamiento) terminó con error", slog.Any("error", err))
		os.Exit(1)
	}
}

func run(ctx context.Context, dsn string) error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if dsn == "" {
		return fmt.Errorf("migrate: falta %s (credencial administrativa del bootstrap)", envDBAdmin)
	}

	// Una sola conexión administrativa aplica el esquema: el resolver la devuelve
	// para el rol op_procesamiento porque es la credencial admin la que crea el
	// esquema y el rol. migrate.Aplicar serializa corridas simultáneas con un
	// advisory lock dentro de su transacción (platform-go v0.1.13, DT-37).
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("migrate: conectar con la credencial admin: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	resolver := func(string) (migrate.Ejecutor, error) { return conn, nil }

	m := migrations.Modulo()
	logger.Info("aplicando migraciones", slog.String("modulo", m.Nombre))
	if err := migrate.Aplicar(ctx, m, resolver); err != nil {
		return err
	}

	// search_path del rol: el relay de outbox (platform-go/outbox) consulta la
	// tabla `outbox` sin calificar el esquema (E2-T14). Tras aplicar, el rol ya existe.
	if _, err := conn.Exec(ctx, "ALTER ROLE "+migrations.Rol+" SET search_path TO "+migrations.Esquema); err != nil {
		return fmt.Errorf("migrate: fijar search_path de %s: %w", migrations.Rol, err)
	}

	logger.Info("bootstrap de base de datos completo", slog.String("modulo", m.Nombre))
	return nil
}
