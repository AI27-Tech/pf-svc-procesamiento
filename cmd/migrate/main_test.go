package main

import (
	"context"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-svc-procesamiento/internal/dbtest"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
)

func TestRunSinDSNFalla(t *testing.T) {
	if err := run(context.Background(), ""); err == nil {
		t.Fatal("sin DB_ADMIN_URL debe fallar")
	}
}

// El bootstrap aplicado dos veces deja el mismo estado: mismas tablas y el rol
// creado. Se salta sin PROCESAMIENTO_TEST_DB, como las demás de integración.
func TestRunIdempotente(t *testing.T) {
	dsn := dbtest.DSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	dbtest.Serializar(t, ctx)
	admin, closeAdmin := dbtest.AdminConn(t, ctx)

	limpiar := func() {
		dbtest.Exec(t, ctx, admin, `DROP SCHEMA IF EXISTS procesamiento CASCADE`)
		dbtest.Exec(t, ctx, admin, `DROP ROLE IF EXISTS op_procesamiento`)
	}
	limpiar()
	t.Cleanup(func() { limpiar(); closeAdmin() })

	tablas := func() (n int) {
		if err := admin.QueryRow(ctx, `
			SELECT count(*) FROM information_schema.tables WHERE table_schema = 'procesamiento'`).Scan(&n); err != nil {
			t.Fatalf("contar tablas: %v", err)
		}
		return n
	}

	if err := run(ctx, dsn); err != nil {
		t.Fatalf("primera corrida: %v", err)
	}
	primera := tablas()
	if err := run(ctx, dsn); err != nil {
		t.Fatalf("segunda corrida: %v", err)
	}
	if segunda := tablas(); primera == 0 || segunda != primera {
		t.Fatalf("tablas tras 1ª=%d y 2ª=%d: deben ser iguales y mayores que 0", primera, segunda)
	}

	var existe bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, migrations.Rol).Scan(&existe); err != nil || !existe {
		t.Fatalf("el rol %s debe existir (err=%v)", migrations.Rol, err)
	}
}
