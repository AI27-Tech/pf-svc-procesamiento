# pf-svc-procesamiento

Desplegable **`tracking`** de AI27 (DEC-159): recibe la señal de GPS de los
proveedores y mantiene el estado vivo y la traza de las unidades. El primer
incremento integra **solo Motive**; la recepción de la señal (API REST y
webhooks) sale de la cuenta de Motive de AI27 (DEC-151, DEC-153).

**ingest** normaliza la señal y trae el cliente HTTP de polling de Motive;
**procesamiento** persiste en PostgreSQL (`dispositivo_gps`, `posicion`,
`posicion_actual`, 90 días de retención), mantiene la proyección `unidad_viaje`
desde el bus y atribuye cada posición a su unidad, viaje y cliente (corte C,
DEC-159). Expone la lectura interna de posiciones por viaje (contrato
`tracer.51`). Todavía no hay webhooks de red ni Dockerfile/Makefile.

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

## Lectura de posiciones por viaje

`GET /api/v1/viajes/{id}/posiciones` (`listarPosicionesViaje`, contrato
`procesamiento.yaml` de `tracer.52`). La llama `bff`; acepta las audiencias Interno y
Cliente (DEC-159 #16.13).

- Viaje que no existe en la proyección `unidad_viaje`: `404`.
- Viaje fuera de curso (no está en `EN_EMBARQUE`, `EN_TRANSITO`, `EN_DESTINO` ni
  `EN_DESCARGA`): `200` con `posiciones: []`.
- Viaje en curso: la `posicion_actual` de cada unidad de la escolta vigente, en el
  orden de la escolta, solo si el viaje en curso de esa unidad es este mismo
  (misma regla que la atribución). Las unidades sin posición se omiten.
- `rumbo` y `velocidad` van `null` si el proveedor no los entrega; `0` es un valor.
  Nunca salen `vehicle_id`, `gps_id` ni el payload. No hay campo de frescura: el
  consumidor calcula la antigüedad desde `located_at`.

**Autenticación y alcance.** Exige bearer (JWT verificado con `platform-go/auth`: firma
contra el JWKS, `exp` y audiencia técnica). Sin token o con token inválido, `401`.

- **Interno:** pasa como hasta ahora. Como defensa en profundidad (DT-32 punto 2)
  los roles `reaccion`, `cotizacion` y `ejecutivo` reciben `403`, igual que en `bff`.
- **Cliente:** solo si el `cliente_id` del viaje en la proyección `unidad_viaje` es
  el `tenant` del token. Si no coincide, el viaje no existe o el tenant viene
  vacío: `404`, el mismo de un viaje inexistente, para no revelar que existe. Si
  coincide, la respuesta es idéntica a la Interna; `bff` la mapea a la forma del
  cliente.
- **Otra audiencia:** `403`.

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

## Lectura de posiciones por viaje

`GET /api/v1/viajes/{id}/posiciones` (`listarPosicionesViaje`, contrato
`procesamiento.yaml` de `tracer.52`). La llama `bff`; acepta las audiencias Interno y
Cliente (DEC-159 #16.13).

- Viaje que no existe en la proyección `unidad_viaje`: `404`.
- Viaje fuera de curso (no está en `EN_EMBARQUE`, `EN_TRANSITO`, `EN_DESTINO` ni
  `EN_DESCARGA`): `200` con `posiciones: []`.
- Viaje en curso: la `posicion_actual` de cada unidad de la escolta vigente, en el
  orden de la escolta, solo si el viaje en curso de esa unidad es este mismo
  (misma regla que la atribución). Las unidades sin posición se omiten.
- `rumbo` y `velocidad` van `null` si el proveedor no los entrega; `0` es un valor.
  Nunca salen `vehicle_id`, `gps_id` ni el payload. No hay campo de frescura: el
  consumidor calcula la antigüedad desde `located_at`.

**Autenticación.** Exige bearer (JWT verificado con `platform-go/auth`: firma contra
el JWKS, `exp` y audiencia técnica). Sin token o con token inválido, `401`. Solo la
audiencia de dominio `Interno` pasa; `Cliente` recibe `403` (el contrato solo
declara `401` y `404`; el `403` sigue la taxonomía de la plataforma). Los roles
finos los decide `bff`.

| Variable | Obligatoria | Qué es |
|---|---|---|
| `JWKS_URL` | para montar la ruta | JWKS del IdP interno. Sin ella la ruta **no se monta** (se avisa en el log) |
| `JWT_AUDIENCIA_ESPERADA` | si hay `JWKS_URL` | Audiencia técnica esperada del token. Falta = error de arranque |

La ruta solo existe con módulos (pool): en standalone (I5) no se monta y
`/health` y `/ready` no cambian. Elegimos "no montar" en vez de "montar abierta" o
"montar y responder 401 siempre": una ruta ausente no puede filtrar datos por una
mala configuración, y no obliga a los despliegues actuales (ingesta y proyección)
a definir auth para seguir arrancando.

**Deuda: revocación de sesiones.** Esta ruta verifica firma, expiración y
audiencia, pero **no** consulta si la sesión fue revocada. Esa consulta requiere la
arista restringida a `identidad`, que `procesamiento` no tiene declarada en
`arch-test` (`procesamiento: []`) y que no se agrega aquí. Mitigación: `bff`
aplica la revocación antes de llamar. Cerrar la deuda requiere una decisión de
arquitectura (DEC/ADR).
El punto de rol de DT-32 ya se cubre aquí; la revocación sigue pendiente.

## Ramas

`pf-proc-m` (main) / `pf-proc-d` (desarrollo) / `pf-proc-q` (QA), según
`docs/arquitectura/repo-convention.md`. El trabajo entra por rama `feat/`,
`fix/` o `chore/` con PR hacia `pf-proc-d`.

## Repo público

Este repositorio es **público**: no se commitean secretos, credenciales,
cadenas de conexión ni payloads reales de Motive (ni de ningún proveedor).
Los ejemplos y pruebas usan datos ficticios.
