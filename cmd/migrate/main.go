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

// claveLockMigrate serializa corridas simultáneas del bootstrap (pg_advisory_lock
// de sesión). Propia de procesamiento: las demás claves del workspace son de
// pruebas (727224 operacion, 727225 reportes, 748227 mensajeria, 748228
// procesamiento/dbtest) y esta no debe coincidir con ninguna, porque las pruebas
// sostienen su lock mientras corren el bootstrap.
const claveLockMigrate = 748230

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
	// esquema y el rol.
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("migrate: conectar con la credencial admin: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	// Sin lock, dos corridas a la vez fallan con "tuple concurrently updated" en
	// el 0001. El lock es de sesión: se libera al cerrar la conexión.
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", claveLockMigrate); err != nil {
		return fmt.Errorf("migrate: tomar lock del bootstrap: %w", err)
	}
	defer func() { _, _ = conn.Exec(ctx, "SELECT pg_advisory_unlock($1)", claveLockMigrate) }()

	resolver := func(string) (migrate.Ejecutor, error) { return conn, nil }

	m := migrations.Modulo()
	logger.Info("aplicando migraciones", slog.String("modulo", m.Nombre))
	if err := migrate.Aplicar(ctx, m, resolver); err != nil {
		return err
	}

	// Sin ALTER ROLE ... SET search_path (a diferencia de mensajeria): procesamiento
	// no usa outbox y fija el search_path por transacción en el código.
	logger.Info("bootstrap de base de datos completo", slog.String("modulo", m.Nombre))
	return nil
}
