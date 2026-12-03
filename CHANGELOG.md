# CHANGELOG — pf-svc-procesamiento

## 2026:12:03 12:00

**Resumen:** El viaje de una unidad pasa a ser el viaje EN CURSO (DEC-159). Una unidad puede tener varios viajes no terminales a la vez porque la reserva de operacion solo bloquea una ventana de 3 horas; eso es válido, así que `ErrViajeVigenteAmbiguo` desaparece.

**Cambios:**
- `procesamiento`: `ViajeVigente` se reemplaza por `ViajeEnCurso(unidad_id) (UnidadViaje, ok bool, error)`. Solo cuenta un viaje con la unidad en la escolta y estado `EN_EMBARQUE`, `EN_TRANSITO`, `EN_DESTINO` o `EN_DESCARGA` (tokens de `estados`). Si hay más de uno, devuelve el asignado primero a esa unidad. Sin ninguno devuelve `ok=false` y error nil: posición de unidad sin viaje y sin cliente, caso normal.
- `procesamiento`: se eliminan `ErrSinViajeVigente` y `ErrViajeVigenteAmbiguo`.
- `procesamiento`: `UnidadViaje.AsignadaEn` guarda la marca por unidad: `asignada_en` de `viaje.asignado`; en `viaje.reasignado` las unidades que permanecen conservan su marca y las nuevas toman `reasignado_en`.
- `migrations`: `0003_unidad_viaje.sql` (aún no está en `-d`) agrega `asignada_en JSONB` (`{unidad_id: marca}`) en lugar de una migración 0004.
- Pruebas: dos viajes activos con uno en curso, dos en curso, ninguno en curso (`ASIGNADO`/`APTO_PARA_SALIDA`), terminal, reasignación que conserva marca (unitaria e integración).

**Archivos modificados:**
- `procesamiento/asignacion.go`
- `procesamiento/asignacion_test.go`
- `procesamiento/asignacion_integration_test.go`
- `migrations/procesamiento/0003_unidad_viaje.sql`
- `CHANGELOG.md`

## 2026:12:02 17:52

**Resumen:** Proyección `unidad_viaje` de procesamiento (DEC-159 #6/#7, E2-T9, parte de datos): mantiene, desde los eventos `viaje.*`, el viaje, su cliente, su estado y la escolta vigente, y responde qué viaje vigente tiene una unidad. Sin endpoint HTTP y sin cablear el bus en `cmd/tracking`.

**Cambios:**
- `go.mod`: pin de `pf-pkg-contracts/packages/api-client-go` en `v0.1.0-tracer.50` (paquetes `estados` y `registro`, compartidos). `go build ./...` inmediato sin renombres de enums.
- `migrations`: `0003_unidad_viaje.sql` crea `procesamiento.unidad_viaje` (solo identificadores, sin FK) e `inbox_evento`; grants mínimos a `op_procesamiento` (`SELECT/INSERT/UPDATE` y `SELECT/INSERT`, sin `DELETE`). Idempotente.
- `procesamiento`: `DecodificarCambio` lee el payload como lo serializa `operacion` (`asignada_en`, `a_estado`/`cambiado_en`, campos extra ignorados); `AplicarCambio` es pura: `viaje.creado` siembra viaje→cliente, `viaje.asignado` reemplaza la escolta y deja `ASIGNADO`, `viaje.reasignado` reemplaza la escolta sin tocar el estado, `viaje.estado_cambiado` actualiza el estado. Un evento sin `viaje.creado` previo falla con `ErrViajeDesconocido` (el bus reintenta y cuarentena) y nunca infiere el cliente.
- `procesamiento`: `ProyeccionAsignacion.Aplicar` registra el `evento_id` con `platform-go/inbox` en la misma transacción que el efecto; un duplicado es no-op. `Suscribir` crea el durable `procesamiento` sobre los cuatro `viaje.*`, igual que reportes.
- `procesamiento`: `ViajeVigente(unidad_id)` devuelve el viaje no terminal (terminal según `estados.EsTerminal`) y su cliente; `ErrSinViajeVigente` y `ErrViajeVigenteAmbiguo` si no hay uno solo.
- Pruebas unitarias de decodificación y lógica pura; pruebas de integración con Postgres (se saltan sin `PROCESAMIENTO_TEST_DB`).
- Bloqueo contractual (no se cambió el contrato): el registro de `tracer.50` no lista `procesamiento` en `consumidores_durables` de `viaje.*`; el runtime no lo impide, pero requiere una ola contractual.

**Archivos modificados:**
- `procesamiento/asignacion.go`
- `procesamiento/asignacion_test.go`
- `procesamiento/asignacion_integration_test.go`
- `procesamiento/almacen_integration_test.go`
- `migrations/procesamiento/0003_unidad_viaje.sql`
- `go.mod`
- `go.sum`
- `README.md`
- `CHANGELOG.md`

## 2026:12:02 14:24

**Resumen:** Ajuste del parser de polling de Motive a la forma verificada contra la API real (DEC-159): envelope `vehicles` + `pagination`, posición dentro de `current_location`, `id` numérico serializado sin decimales y `number`/`vin` como atributos del dispositivo. `received_at` lo fija el reloj del sistema al parsear.

**Cambios:**
- `ingest`: `ParsePolling` acepta la forma real y conserva la previa (`id` como cadena o `vehicle_id`, sin `pagination`). Se leen `kph`, `bearing`, `vehicle_state` y `located_at` de `current_location`; `number` y `vin` viajan en la muestra normalizada sin imprimirse en logs. Un `vehicles` vacío devuelve cero posiciones.
- `ingest`: `ParsePolling` y `ParseWebhookV2` toman `received_at` de `time.Now().UTC()` al parsear; se elimina el parámetro que lo inyectaba.
- Fixtures sintéticos nuevos para la forma real, ceros válidos de `bearing`/`kph`, opcionales ausentes y página vacía; no contienen VIN, placas, coordenadas ni payloads reales.

**Archivos modificados:**
- `ingest/motive.go`
- `ingest/normalizador.go`
- `ingest/normalizador_test.go`
- `ingest/testdata/polling.json`
- `ingest/testdata/polling_real.json`
- `ingest/testdata/polling_ceros.json`
- `ingest/testdata/polling_opcionales_ausentes.json`
- `ingest/testdata/polling_pagina_vacia.json`
- `ingest/testdata/webhook_v2.json`
- `CHANGELOG.md`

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
