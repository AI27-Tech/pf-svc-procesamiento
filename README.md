# pf-svc-procesamiento

Desplegable **`tracking`** de AI27 (DEC-159): recibe la señal de GPS de los
proveedores y mantiene el estado vivo y la traza de las unidades. El primer
incremento integra **solo Motive**; la recepción de la señal (API REST y
webhooks) sale de la cuenta de Motive de AI27 (DEC-151, DEC-153).

**ingest** normaliza la señal y trae el cliente HTTP de polling de Motive;
**procesamiento** persiste en PostgreSQL (`dispositivo_gps`, `posicion`,
`posicion_actual`, 90 días de retención), mantiene la proyección `unidad_viaje`
desde el bus y atribuye cada posición a su unidad, viaje y cliente (corte C,
DEC-159). Todavía no hay webhooks de red, endpoints HTTP de lectura (llegan con
la ola de contrato `tracer.51`) ni Dockerfile/Makefile.

## Estructura

| Ruta | Qué es |
|---|---|
| `cmd/tracking` | Arranque del desplegable: standalone (I5) o con DB, bus y polling de Motive |
| `ingest` | Normaliza la señal sin interpretarla; parsers que reciben `[]byte` y `ClienteMotive` (polling HTTP) |
| `procesamiento` | Dueño de dispositivos, posiciones, estado vivo y traza; persistencia con `pgxpool` y reloj inyectable; atribución y worker de polling |
| `migrations` | Migraciones embebidas (`0001` estructura, `0002` grants, `0003` `unidad_viaje` e inbox) para `platform-go/migrate` |

## Pruebas

```bash
go test ./...                 # unitarias; las de Postgres se saltan sin DSN
PROCESAMIENTO_TEST_DB="postgres://localhost:5432/postgres?sslmode=disable" go test ./...
```

Las pruebas de integración aplican las migraciones reales y se saltan si
`PROCESAMIENTO_TEST_DB` no está definido. Los fixtures de `ingest/testdata` son
sintéticos: no contienen credenciales ni payloads reales de Motive.

## Correr local (standalone, I5)

```bash
SERVICE_NAME=tracking HTTP_ADDR=:8080 go run ./cmd/tracking

curl localhost:8080/health   # {"status":"ok"}
curl localhost:8080/ready    # {"status":"ok"}
```

## Correr con módulos (DB, bus y polling de Motive)

Si `DB_PROCESAMIENTO_URL` y `NATS_URL` están definidas, `cmd/tracking` abre el pool
del rol `op_procesamiento`, suscribe el consumidor durable `procesamiento`
(proyección `unidad_viaje`) y, si hay `MOTIVE_API_KEY`, arranca el polling. Sin
ninguna de las dos arranca standalone. Definir solo una es un error de arranque.
Las migraciones las aplica el bootstrap con credencial administrativa (DEC-096),
no este binario.

| Variable | Obligatoria | Qué es |
|---|---|---|
| `DB_PROCESAMIENTO_URL` | con módulos | DSN del pool del rol `op_procesamiento` |
| `NATS_URL` | con módulos | NATS con JetStream |
| `MOTIVE_API_KEY` | para el polling | API key de Motive. **Solo por entorno**: nunca en código, logs, errores ni PR |
| `MOTIVE_API_BASE_URL` | no | Por defecto `https://api.gomotive.com` |
| `MOTIVE_POLL_INTERVAL` | no | Duración Go (`30s`). Por defecto `30s`, mínimo `1s` |

> **30 s es SOLO para la prueba local** (DEC-159 #16.9). El valor de producción
> será menor y se fija después de medir la cadencia real de los vehículos y el
> costo de la API de Motive.

El polling pide `GET /v3/vehicle_locations` (`per_page=100`, `page_no` hasta una
página vacía o hasta alcanzar `pagination.total`), sin reintentos: si un ciclo
falla, el siguiente vuelve a consultar. Cada posición se atribuye así: vehículo de
Motive → `dispositivo_gps` → `unidad_id` → viaje **en curso** → `viaje_id` y
`cliente_id`. Sin dispositivo o sin unidad queda **no atribuida** (`unidad_id`
nulo); sin viaje en curso queda con unidad pero sin viaje ni cliente. Cada ciclo
loguea solo conteos (`recibidas`, `duplicadas`, `no_atribuidas`, `sin_viaje`,
`errores`), sin coordenadas ni VIN. `/ready` incluye `db_procesamiento` y el
readiness de cada worker.

Para registrar los vehículos de prueba: `docs/cargar-correspondencia-local.md`
(con placeholders; los ids reales no van en el repo).

**Brecha conocida (DT-31):** `tracer.50` no lista `procesamiento` como consumidor
durable de `viaje.*`; la ola `tracer.51` lo agrega. El bus no lo impide en
runtime, así que el consumidor se suscribe ya.

## Ramas

`pf-proc-m` (main) / `pf-proc-d` (desarrollo) / `pf-proc-q` (QA), según
`docs/arquitectura/repo-convention.md`. El trabajo entra por rama `feat/`,
`fix/` o `chore/` con PR hacia `pf-proc-d`.

## Repo público

Este repositorio es **público**: no se commitean secretos, credenciales,
cadenas de conexión ni payloads reales de Motive (ni de ningún proveedor).
Los ejemplos y pruebas usan datos ficticios.
