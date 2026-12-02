# CHANGELOG — pf-svc-procesamiento

## 2026:12:02 13:55

**Resumen:** Persistencia y normalizador de GPS de tracking (DEC-159, E2-T6/T7): módulos `ingest` y `procesamiento` con migraciones embebidas, deduplicación, estado vivo, purga de 90 días y reloj inyectable, sin cliente HTTP de Motive ni webhooks de red.

**Cambios:**
- `ingest`: normalizador puro (`Normalizar`) que valida coordenadas, timestamps y payload; `dedup_key` determinista SHA-256 sobre fuente, vehículo, `located_at` y contenido canónico. Adaptadores de parsing `ParsePolling` y `ParseWebhookV2` que reciben `[]byte`, con fixtures sintéticos (sin credenciales ni payloads reales).
- `procesamiento`: almacén con `pgxpool` para `dispositivo_gps`, `posicion` y `posicion_actual`; deduplicación por `dedup_key`, estado vivo que solo avanza con `located_at` más reciente, reconstrucción desde la serie y purga por `received_at < now - 90 días` con reloj inyectado. `unidad_viaje` queda fuera para el PR de proyección.
- `migrations`: `0001_init.sql` (esquema `procesamiento`, rol `op_procesamiento`, tablas) y `0002_grants.sql` (privilegio mínimo; `DELETE` solo en `posicion`), aplicadas con `platform-go/migrate` y idempotentes.
- Pruebas unitarias del normalizador, dedup, orden y corte de purga; pruebas de integración con Postgres real que se saltan si `PROCESAMIENTO_TEST_DB` no está definido (grants, idempotencia, dedup, orden, reconstrucción y purga con reloj fijo).
- README y arranque standalone actualizados; sin endpoints HTTP, NATS, Redis, workers ni tipos de `pf-pkg-contracts`.

**Archivos modificados:**
- `ingest/normalizador.go`
- `ingest/motive.go`
- `ingest/normalizador_test.go`
- `ingest/testdata/polling.json`
- `ingest/testdata/webhook_v2.json`
- `procesamiento/almacen.go`
- `procesamiento/almacen_test.go`
- `procesamiento/almacen_integration_test.go`
- `migrations/migrations.go`
- `migrations/procesamiento/0001_init.sql`
- `migrations/procesamiento/0002_grants.sql`
- `internal/dbtest/dbtest.go`
- `cmd/tracking/main.go`
- `go.mod`
- `go.sum`
- `README.md`
- `CHANGELOG.md`

## 2026:12:01 17:24

**Resumen:** Scaffolding inicial del desplegable tracking (DEC-159): arranque standalone, módulos ingest y procesamiento, y tooling de CI/PR.

**Cambios:**
- Se creó el arranque standalone `cmd/tracking` (I5): `config.Load()` sin variables requeridas, logger slog JSON, `observability.Init` con warn si falla, `server.New`, `srv.MarkReady()` y `srv.Start(ctx)`.
- Se crearon los paquetes `ingest` (normaliza la señal sin interpretarla) y `procesamiento` (dueño de dispositivos, posiciones, estado vivo y traza) solo con documentación.
- Se fijó el módulo `github.com/AI27-Tech/pf-svc-procesamiento` con Go 1.27 y `pf-pkg-platform-go v0.1.9`.
- Se agregaron README, .gitignore, regla de CHANGELOG, plantilla de PR y workflows de CI y promoción.

**Archivos modificados:**
- `cmd/tracking/main.go`
- `ingest/doc.go`
- `procesamiento/doc.go`
- `go.mod`
- `go.sum`
- `.gitignore`
- `README.md`
- `CHANGELOG.md`
- `.kiro/steering/changelog.md`
- `.github/pull_request_template.md`
- `.github/workflows/ci.yml`
- `.github/workflows/promotion-pr-dq.yml`
- `.github/workflows/promotion-pr-qm.yml`
