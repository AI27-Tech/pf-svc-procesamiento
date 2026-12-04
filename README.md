# pf-svc-procesamiento

Desplegable **`tracking`** de AI27 (DEC-159): recibe la señal de GPS de los
proveedores y mantiene el estado vivo y la traza de las unidades. El primer
incremento integra **solo Motive**; la recepción de la señal (API REST y
webhooks) sale de la cuenta de Motive de AI27 (DEC-151, DEC-153).

**ingest** normaliza la señal y trae el cliente HTTP de polling de Motive;
**procesamiento** persiste en PostgreSQL (`posicion`, `posicion_actual`, 90 días
de retención), mantiene desde el bus las proyecciones `unidad_viaje`,
`enlace_motive` y `unidad_estado`, y atribuye cada posición a su unidad, viaje y
cliente (corte C, DEC-159; enlace por vigencia, E2-T12, DEC-163). Expone la lectura
interna de posiciones por viaje y la lista de vehículos de Motive sin enlazar
(contrato `tracer.53`). Todavía no hay webhooks de red ni Dockerfile/Makefile.

## Estructura

| Ruta | Qué es |
|---|---|
| `cmd/tracking` | Arranque del desplegable: standalone (I5) o con DB, bus y polling de Motive |
| `ingest` | Normaliza la señal sin interpretarla; parsers que reciben `[]byte` y `ClienteMotive` (polling HTTP) |
| `procesamiento` | Dueño de dispositivos, posiciones, estado vivo y traza; persistencia con `pgxpool` y reloj inyectable; atribución y worker de polling |
| `migrations` | Migraciones embebidas (`0001` estructura, `0002` grants, `0003` `unidad_viaje` e inbox, `0004` UPDATE de `unidad_id`/`gps_id` en la serie, `0005` y `0006` enlace, roster y vehículos vistos con sus grants) para `platform-go/migrate` |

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
(proyecciones `unidad_viaje`, `enlace_motive` y `unidad_estado`) y, si hay
`MOTIVE_API_KEY`, arranca el polling. Sin
ninguna de las dos arranca standalone. Definir solo una es un error de arranque.
Las migraciones no las aplica este binario: las aplica el bootstrap
`cmd/migrate` con credencial administrativa (DEC-096), una vez por despliegue y
antes de arrancar `cmd/tracking`. Crea el esquema `procesamiento`, el rol
`op_procesamiento` y sus grants. Es idempotente: correrlo de nuevo deja el mismo
estado. Sale con código `0` si terminó y `1` ante cualquier error.

```bash
DB_ADMIN_URL="postgres://<usuario-admin>@<host>:5432/<base>" go run ./cmd/migrate
```

`DB_ADMIN_URL` debe permitir `CREATE SCHEMA` y `CREATE ROLE`; es una credencial
solo del paso de despliegue y nunca se le pasa a `cmd/tracking`. La contraseña
del rol `op_procesamiento` para `DB_PROCESAMIENTO_URL` la fija el despliegue, no
este bootstrap.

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
Motive → enlace vigente → vehículo del catálogo → unidad vigente → viaje **en
curso** → `viaje_id` y `cliente_id`. Sin enlace o sin unidad vigente en ese
instante queda **no atribuida** (`unidad_id` nulo); sin viaje en curso queda con
unidad pero sin viaje ni cliente. Cada ciclo
loguea solo conteos (`recibidas`, `duplicadas`, `no_atribuidas`, `sin_viaje`,
`errores`), sin coordenadas ni VIN. `/ready` incluye `db_procesamiento` y el
readiness de cada worker.

## Enlace de vehículos de Motive (E2-T12, DEC-163)

El enlace y el roster llegan por eventos con datos, sin llamar a `catalogos` ni a
`operacion` (DEC-163 #16, DEC-159 #16.13). El durable `procesamiento` consume,
además de `viaje.*`, `enlace_motive.cambiado` (de `catalogos`) y `unidad.cambiada`
(de `operacion`); un solo durable porque el nombre del consumidor es por módulo.

| Tabla | Qué guarda |
|---|---|
| `enlace_motive` | Una fila por `enlace_id`: `fuente`, `vehicle_id`, `vehiculo_id`, `vigente_desde`, `vigente_hasta`, `causa`, `cambiado_en`. Se conserva la de `cambiado_en` más reciente; una vigencia cerrada no se reabre |
| `unidad_estado` | La SECUENCIA de estados de cada unidad (`unidad_id`, `vehiculo_id`, `activa`, `cambiada_en`), no solo el último. Idempotente por (`unidad_id`, `cambiada_en`) |
| `vehiculo_visto` | Por cada vehículo de Motive recibido: `number`, `vin` y la primera y la última muestra (`received_at`). Alimenta la lista «sin enlazar» sin leer el payload |

**Resolución en el instante `t = located_at`** (no `received_at`; función SQL
`procesamiento.unidad_en`, una sola definición para la muestra nueva y la
reatribución): enlace de `(fuente, vehicle_id)` con `vigente_desde <= t < vigente_hasta`
(si se traslapan por llegada desordenada gana el `vigente_desde` más reciente);
luego, de cada unidad, su estado más reciente con `cambiada_en <= t`, que cuenta si
tiene ese `vehiculo_id` y está `activa` (empate: `cambiada_en` más reciente y luego
`unidad_id` mayor). Una muestra anterior al primer enlace o al primer estado queda
sin unidad: no se adivina. Los eventos se aplican sin depender del orden de llegada.

**Reatribución.** Al llegar un enlace o un estado activo, las muestras ya guardadas
con `unidad_id` NULL de los vehículos enlazados a ese vehículo del catálogo se
completan en la misma transacción. Nunca se reescribe una muestra que ya tenía
unidad (DEC-163 #8). `posicion_actual` no se toca ahí: se completa cuando el
polling repite o renueva la muestra (DT-38).

**Retención.** Estas tres tablas son estado, no serie: no entran a la purga de 90
días de `posicion`. Solo guardan identificadores, vigencias, `number` y `vin`; no
guardan posiciones.

**`dispositivo_gps` es transitorio.** Solo se usa para un vehículo de Motive que
NUNCA ha tenido un enlace (la carga manual de la demo,
`docs/cargar-correspondencia-local.md`). Con cualquier enlace, vigente o cerrado, el
enlace es la única fuente: un enlace quitado o un vehículo dado de baja no se
atribuye por la fila vieja. Plan de retiro: cuando todos los vehículos de Motive
estén enlazados se retira el respaldo y la tabla.

## Vehículos de Motive sin enlazar

`GET /api/v1/vehiculos-motive/sin-enlazar` (`listarVehiculosMotiveSinEnlazar`,
`tracer.53`). Lista, en orden de `vehicle_id` ascendente, los vehículos de Motive
de los que `tracking` ya recibió muestras y que no tienen enlace **vigente
ahora**; un vehículo que Motive no lista no aparece (DEC-163 #15). Cada elemento
trae `vehicle_id`, `number`, `vin` (nulos si Motive no los trae) y la primera y la
última muestra (`received_at`). Páginas de 100 con cursor opaco (el `vehicle_id` en
base64 URL); un cursor inválido es `400`. Sin posiciones, payload ni `gps_id`.

Solo audiencia Interna y solo `administrador`, `coordinador` y `jefe_operativo`
(DEC-163 #3); cualquier otro rol o la audiencia Cliente recibe `403`, sin token
`401`. Mismos requisitos de JWT y de montaje que la lectura de posiciones (sin
`JWKS_URL` no se monta) y la misma deuda de revocación de sesiones.

**Brecha DT-31 cerrada** en `tracer.51`: `procesamiento` ya figura como consumidor
durable de `viaje.*`, y en `tracer.53` también de `enlace_motive.cambiado` y
`unidad.cambiada`.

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

- **Interno:** solo los roles `administrador`, `jefe_operativo`, `monitorista`,
  `supervisor` y `coordinador` (lista de permitidos, la misma de `bff`; DT-32
  punto 2). Cualquier otro rol interno, como `reaccion`, `cotizacion` y
  `ejecutivo`, recibe `403`.
- **Cliente:** solo si el `cliente_id` del viaje en la proyección `unidad_viaje` es
  el `tenant` del token. Si no coincide, el viaje no existe o el tenant viene
  vacío: `404`, el mismo de un viaje inexistente, para no revelar que existe. Si
  coincide, la respuesta es idéntica a la Interna; `bff` la mapea a la forma del
  cliente.
- **Otra audiencia:** `403`.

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
