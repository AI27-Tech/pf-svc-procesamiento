package main

import (
	"context"
	"io/fs"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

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
	grantsPrimera := foto(t, ctx, admin)
	if err := run(ctx, dsn); err != nil {
		t.Fatalf("segunda corrida: %v", err)
	}
	if segunda := tablas(); primera == 0 || segunda != primera {
		t.Fatalf("tablas tras 1ª=%d y 2ª=%d: deben ser iguales y mayores que 0", primera, segunda)
	}

	if grantsSegunda := foto(t, ctx, admin); !reflect.DeepEqual(grantsPrimera, grantsSegunda) {
		t.Fatalf("la foto de privilegios cambió al reaplicar:\n1ª=%v\n2ª=%v", grantsPrimera, grantsSegunda)
	}
	// 0002 sola (un corte antes de 0003) tampoco debe quitar lo que otorga 0003.
	e := migrations.Modulo().Esquemas[0]
	// 0001 va antes porque 0007 retiró dispositivo_gps y 0002 la nombra.
	for _, f := range []string{"0001_init.sql", "0002_grants.sql"} {
		sqlf, err := fs.ReadFile(e.FS, e.Dir+"/"+f)
		if err != nil {
			t.Fatalf("leer %s: %v", f, err)
		}
		dbtest.Exec(t, ctx, admin, string(sqlf))
	}
	// Tras reaplicar, el rol conserva lo que otorga 0003 (el REVOKE de 0002 no lo quita).
	for tabla, privs := range map[string][]string{
		"unidad_viaje": {"SELECT", "INSERT", "UPDATE"},
		"inbox_evento": {"SELECT", "INSERT"},
	} {
		for _, p := range privs {
			var ok bool
			if err := admin.QueryRow(ctx, `SELECT has_table_privilege($1, $2, $3)`, migrations.Rol, "procesamiento."+tabla, p).Scan(&ok); err != nil || !ok {
				t.Fatalf("%s debe tener %s sobre %s tras reaplicar (err=%v)", migrations.Rol, p, tabla, err)
			}
		}
	}

	// El relay del outbox consulta `outbox` sin calificar: el rol debe resolverla
	// por search_path (E2-T14). Lo fija run, no una migración.
	var config []string
	if err := admin.QueryRow(ctx, `SELECT rolconfig FROM pg_roles WHERE rolname = $1`, migrations.Rol).Scan(&config); err != nil ||
		!reflect.DeepEqual(config, []string{"search_path=procesamiento"}) {
		t.Fatalf("search_path del rol = %v (err=%v)", config, err)
	}
	for tabla, privs := range map[string][]string{"outbox": {"SELECT", "INSERT", "UPDATE"}, "sin_senal_viaje": {"DELETE"}, "parametro": {"UPDATE"}} {
		for _, p := range privs {
			var ok bool
			if err := admin.QueryRow(ctx, `SELECT has_table_privilege($1, $2, $3)`, migrations.Rol, "procesamiento."+tabla, p).Scan(&ok); err != nil || !ok {
				t.Fatalf("%s debe tener %s sobre %s (err=%v)", migrations.Rol, p, tabla, err)
			}
		}
	}
	var borra bool
	if err := admin.QueryRow(ctx, `SELECT has_table_privilege($1, 'procesamiento.outbox', 'DELETE')`, migrations.Rol).Scan(&borra); err != nil || borra {
		t.Fatalf("el outbox no se borra (err=%v)", err)
	}

	var existe bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, migrations.Rol).Scan(&existe); err != nil || !existe {
		t.Fatalf("el rol %s debe existir (err=%v)", migrations.Rol, err)
	}
}

// foto devuelve las tablas del esquema y los privilegios de op_procesamiento,
// ordenados, para comparar corridas.
func foto(t *testing.T, ctx context.Context, admin interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) []string {
	t.Helper()
	rows, err := admin.Query(ctx, `
		SELECT 'tabla ' || table_name FROM information_schema.tables WHERE table_schema = 'procesamiento'
		UNION ALL
		SELECT 'grant ' || table_name || ' ' || privilege_type FROM information_schema.role_table_grants
		 WHERE table_schema = 'procesamiento' AND grantee = $1
		ORDER BY 1`, migrations.Rol)
	if err != nil {
		t.Fatalf("foto: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("foto: %v", err)
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		t.Fatal("foto vacía")
	}
	return out
}

// Dos corridas simultáneas sobre una base nueva terminan ambas con éxito
// (sin el lock fallan con "tuple concurrently updated").
func TestRunConcurrente(t *testing.T) {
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

	const n = 4
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Add(1)
		go func() { defer wg.Done(); errs[i] = run(ctx, dsn) }()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("corrida %d: %v", i, err)
		}
	}
}
