// Package dbtest ofrece utilidades para las pruebas de integración de
// procesamiento que requieren Postgres. Replica la forma de los demás repos
// (el dbtest de pf-pkg-platform-go es internal y no se puede importar).
//
// Toda prueba que lo usa se salta (t.Skip) cuando PROCESAMIENTO_TEST_DB no está
// definido, de modo que `go test ./...` sigue en verde en un entorno sin base
// de datos. El DSN debe permitir CREATE ROLE y CREATE SCHEMA.
//
// Ejemplo:
//
//	PROCESAMIENTO_TEST_DB="postgres://localhost:5432/postgres?sslmode=disable" go test ./...
package dbtest

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvDSN es la variable de entorno que activa las pruebas de integración de BD.
const EnvDSN = "PROCESAMIENTO_TEST_DB"

// DSN devuelve el DSN de administración, o salta la prueba si no está definido.
func DSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv(EnvDSN)
	if dsn == "" {
		t.Skipf("se salta la prueba de integración: %s no está definido", EnvDSN)
	}
	return dsn
}

// Serializar toma un lock de sesión (pg_advisory_lock) para que las pruebas de
// integración de distintos paquetes, que comparten una base, no se pisen el
// esquema o el rol. El lock se libera al cerrar la conexión en el Cleanup.
// Mismo patrón que el dbtest de pf-svc-mensajeria.
func Serializar(t *testing.T, ctx context.Context) {
	t.Helper()
	conn, err := pgx.Connect(ctx, DSN(t))
	if err != nil {
		t.Fatalf("dbtest: conectar para serializar: %v", err)
	}
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(748228)"); err != nil {
		_ = conn.Close(ctx)
		t.Fatalf("dbtest: tomar lock de serialización: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
}

// AdminConn abre una conexión de administración para crear o eliminar roles y
// esquemas. El llamador la cierra con la función devuelta.
func AdminConn(t *testing.T, ctx context.Context) (*pgx.Conn, func()) {
	t.Helper()
	conn, err := pgx.Connect(ctx, DSN(t))
	if err != nil {
		t.Fatalf("dbtest: conectar como admin: %v", err)
	}
	return conn, func() { _ = conn.Close(ctx) }
}

// Exec ejecuta una sentencia con la conexión de administración y falla la
// prueba si hay error.
func Exec(t *testing.T, ctx context.Context, conn *pgx.Conn, sql string) {
	t.Helper()
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatalf("dbtest: exec %q: %v", sql, err)
	}
}

// PoolAs abre un pool que asume el rol dado en cada conexión (SET ROLE), de modo
// que los privilegios efectivos sean los del rol y no los del admin que lo abrió.
func PoolAs(t *testing.T, ctx context.Context, role string) (*pgxpool.Pool, func()) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(DSN(t))
	if err != nil {
		t.Fatalf("dbtest: parsear DSN: %v", err)
	}
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize())
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("dbtest: crear pool como %s: %v", role, err)
	}
	return pool, pool.Close
}
