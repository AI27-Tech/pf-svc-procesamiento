# pf-svc-procesamiento

Desplegable **`tracking`** de AI27 (DEC-159): recibe la señal de GPS de los
proveedores y mantiene el estado vivo y la traza de las unidades. El primer
incremento integra **solo Motive**; la recepción de la señal (API REST y
webhooks) sale de la cuenta de Motive de AI27 (DEC-151, DEC-153).

El primer incremento suma la base de **ingest** y **procesamiento**:
normalización de muestras sintéticas de polling/webhooks v2 y persistencia
PostgreSQL (`dispositivo_gps`, `posicion`, `posicion_actual`) con retención de
90 días. Todavía no hay cliente HTTP de Motive, webhooks de red, endpoints,
bus, workers ni Dockerfile/Makefile.

## Estructura

| Ruta | Qué es |
|---|---|
| `cmd/tracking` | Arranque standalone del desplegable (I5): sirve `/health` y `/ready` |
| `ingest` | Normaliza la señal sin interpretarla; adaptadores de parsing que reciben `[]byte` |
| `procesamiento` | Dueño de dispositivos, posiciones, estado vivo y traza; persistencia con `pgxpool` y reloj inyectable |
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

## Ramas

`pf-proc-m` (main) / `pf-proc-d` (desarrollo) / `pf-proc-q` (QA), según
`docs/arquitectura/repo-convention.md`. El trabajo entra por rama `feat/`,
`fix/` o `chore/` con PR hacia `pf-proc-d`.

## Repo público

Este repositorio es **público**: no se commitean secretos, credenciales,
cadenas de conexión ni payloads reales de Motive (ni de ningún proveedor).
Los ejemplos y pruebas usan datos ficticios.
