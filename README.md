# pf-svc-procesamiento

Desplegable **`tracking`** de AI27 (DEC-159): recibe la señal de GPS de los
proveedores y mantiene el estado vivo y la traza de las unidades. El primer
incremento integra **solo Motive**; la recepción de la señal (API REST y
webhooks) sale de la cuenta de Motive de AI27 (DEC-151, DEC-153).

**ingest** normaliza la señal y trae el cliente HTTP de polling de Motive;
**procesamiento** persiste en PostgreSQL (`posicion`, `posicion_actual`, 90 días
de retención), mantiene desde el bus las proyecciones `unidad_viaje`,
`enlace_motive`, `unidad_estado` y los parámetros de Catálogos, y atribuye cada posición a su unidad, viaje y
cliente (corte C, DEC-159; enlace por vigencia, E2-T12, DEC-163). Expone la lectura
de posiciones por viaje, la lista de vehículos de Motive sin enlazar (contrato
`tracer.54`) y el estado del canal de Motive (`tracer.56`, E2-T15), y publica la
alerta de pérdida de señal (contrato `tracer.55`, E2-T14). Purga sola la serie
cruda cada 24 h y guarda en caché las lecturas del mapa (DEC-176). El contrato
fijado en `go.mod` es `api-client-go` `v0.1.0-tracer.56` y la plataforma,
`pf-pkg-platform-go` `v0.1.17`. Todavía no hay webhooks de red ni Dockerfile/Makefile.

## Estructura

| Ruta | Qué es |
|---|---|
| `cmd/tracking` | Arranque del desplegable: standalone (I5) o con DB, bus y polling de Motive |
| `cmd/migrate` | Bootstrap de base: aplica las migraciones con `DB_ADMIN_URL` (DEC-096) |
| `ingest` | Normaliza la señal sin interpretarla; parsers que reciben `[]byte` y `ClienteMotive` (polling HTTP) |
| `procesamiento` | Dueño de posiciones, enlace, roster, estado vivo y traza; persistencia con `pgxpool` y reloj inyectable; atribución y worker de polling |
| `migrations` | Migraciones embebidas (`0001` estructura, `0002` grants, `0003` `unidad_viaje` e inbox, `0004` UPDATE de `unidad_id`/`gps_id` en la serie, `0005` y `0006` enlace, roster y vehículos vistos con sus grants, `0007` retira `dispositivo_gps`, `0008` dirección legible y su índice, `0009` parámetros, `sin_senal_viaje` y outbox de la alerta) para `platform-go/migrate` |
| `internal/dbtest` | Apoyo de las pruebas de integración con Postgres |
| `docs` | `cargar-correspondencia-local.md`: siembra de enlace y unidades para la demo local |

## Pruebas

```bash
go test ./...                 # unitarias; las de Postgres se saltan sin DSN
PROCESAMIENTO_TEST_DB="postgres://localhost:5432/postgres?sslmode=disable" go test ./...
NATS_SERVER_BIN=/ruta/a/nats-server PROCESAMIENTO_TEST_DB=... go test ./...   # además, la prueba por el bus real
```
La prueba de `Suscribir` por el bus (`TestSuscribirPorElBus`) levanta el binario
`nats-server` con JetStream en un puerto libre; sin `NATS_SERVER_BIN` se salta.
La CI levanta Postgres, descarga `nats-server` (versión fijada y verificada por
SHA-256), corre `go test -count=1 -p 1` y falla si alguna prueba se salta o si esa
no corre. Además corre `arch-test` (`v0.1.12`) y compila `cmd/tracking` y
`cmd/migrate`.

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

Si `DB_PROCESAMIENTO_URL` y un bus están definidos (`NATS_URL` con el driver por defecto, o `BUS_DRIVER=aws` o `memory`), `cmd/tracking` abre el pool
del rol `op_procesamiento`, suscribe el consumidor durable `procesamiento`
(proyecciones `unidad_viaje`, `enlace_motive`, `unidad_estado` y los parámetros
de Catálogos), arranca el relay del outbox, el detector de `SIN_SENAL` y la purga
y, si hay `MOTIVE_API_KEY`, el polling. Sin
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
| `NATS_URL` | con módulos, si `BUS_DRIVER` es `nats` o no se define | NATS con JetStream |
| `BUS_DRIVER` | no | `nats` (por defecto), `aws` o `memory` (solo desarrollo: no cruza procesos) |
| `BUS_AWS_TEMA_AMPLIA`, `BUS_AWS_TEMA_RESTRINGIDA`, `BUS_AWS_COLAS` | con `BUS_DRIVER=aws` | ARN de los temas SNS FIFO y JSON `{"<consumidor>": {"url": "...", "dlq_url": "..."}}`. tracking solo necesita la cola `procesamiento`, y su filtro de SNS debe cubrir `viaje.creado`, `viaje.estado_cambiado`, `viaje.asignado`, `viaje.reasignado`, `enlace_motive.cambiado`, `unidad.cambiada` y `parametro.cambiado`: uno más estrecho deja las proyecciones viejas sin error visible. Credenciales y región, por la cadena estándar de AWS. **No usa Redis**: no difunde a las réplicas, así que `REDIS_URL` no se pide |
| `MOTIVE_API_KEY` | para el polling | API key de Motive. **Solo por entorno**: nunca en código, logs, errores ni PR |
| `MOTIVE_API_BASE_URL` | no | Por defecto `https://api.gomotive.com` |
| `MOTIVE_POLL_INTERVAL` | no | Duración Go (`30s`). Por defecto `30s`, mínimo `1s` |
| `SIN_SENAL_INTERVALO` | no | Cada cuánto el detector evalúa la pérdida de señal. Por defecto `5s`, mínimo `1s` |
| `JWKS_URL`, `JWT_AUDIENCIA_ESPERADA` | para las rutas HTTP | Ver «Lectura de posiciones por viaje» |
| `HTTP_ADDR`, `SERVICE_NAME`, `OTEL_EXPORTER_URL` | no | Comunes de `pf-pkg-platform-go` |
| `DB_ADMIN_URL` | solo `cmd/migrate` | Credencial administrativa del paso de despliegue |

**Retención.** `procesamiento.posicion` conserva 90 días (`RetencionPosiciones`,
DEC-159 #9). El worker `purga-posiciones` borra lo vencido una vez al arrancar y
luego cada 24 h (`IntervaloPurga`, sin variable de entorno). Un error se registra
y el bucle sigue; con varias réplicas todas purgan, porque el `DELETE` por corte
es idempotente.

> **30 s es SOLO para la prueba local** (DEC-159 #16.9). La
> **meta de producción es 15 s o
> menos** (`procesamiento.IntervaloPollingMeta`); arriba de eso el arranque lo
> avisa en el log. Se afina tras medir la cadencia real y el costo de la API de
> Motive. El webhook de Motive, que llega con AWS (DEC-159 #16.14), reemplaza esta
> consulta periódica.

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

## Alerta de pérdida de señal (E2-T14, DEC-166)

El detector (`procesamiento.Detector`) evalúa los viajes en curso cada
`SIN_SENAL_INTERVALO`. La edad de cada muestra se mide contra el **último sondeo
exitoso** de Motive, no contra su reloj (DEC-170): así la fase del polling no
cuenta. Un sondeo fallido no avanza ese instante, de modo que con Motive caído la
edad no crece y no se abren condiciones nuevas (supresión de DEC-170 #3; el estado
del canal caído está en la sección siguiente). La condición ya abierta sigue su curso. Tras arrancar,
y sin `MOTIVE_API_KEY`, no se evalúa nada hasta el primer sondeo exitoso. Publica
`sin_senal.detectado` y `sin_senal.recuperado` (agregado `viaje_id`) por el
outbox del módulo; `operacion` los consume.

**Una sola instancia de `tracking`.** El polling y el detector asumen UNA réplica:
el instante del sondeo y el estado del detector viven en memoria. Con dos réplicas
cada una evalúa contra su propio sondeo y la misma unidad puede pasar por
`detectado`, `recuperado`, `detectado`. Pendiente confirmar con infra cuántas
réplicas correrán en AWS; no se resuelve con tablas nuevas.

**Visibilidad.** Una paginación de Motive que termina antes de cubrir
`pagination.total` cuenta como ciclo fallido (lo leído se registra igual); sin
`pagination.total` la página vacía cierra con éxito. El detector avisa con Warn
cuando el sondeo no avanza (a los 2 min y luego cada 5 min) y al arrancar sin
`MOTIVE_API_KEY`, donde no evaluará nunca.

- **Por viaje:** una sola condición aunque haya dos unidades. Cuenta cada unidad
  con el mismo criterio de `listarPosicionesViaje` (el viaje en curso de la unidad
  es este y tiene posición vigente).
- **Regla:** última posición en marcha (`moving` o velocidad > 0) y antigüedad
  mayor que `alerta_sin_senal` (90 s). `detenido` (motor encendido y velocidad
  exactamente 0) rige `frescura_posicion` (300 s). `estacionado` (`off` y 0 km/h),
  la muestra «omitida» y la unidad sin muestra nunca alertan.
- **Parámetros:** `parametro.cambiado` (de Catálogos) se guarda con su
  `cambiado_en` en la misma transacción que el inbox; uno anterior al guardado se
  descarta. Sin evento rigen 300 s y 90 s. Un reinicio usa lo guardado.
- **Estado y outbox atómicos:** `sin_senal_viaje` guarda el último evento por
  viaje y se escribe en la misma transacción que la fila del outbox. El
  `evento_id` es determinista (viaje, tipo, instante): repetir no duplica.
- **`detectado_en`** = max(`located_at` + plazo, último `recuperado_en` + 1 µs,
  entrada de la unidad al viaje). **`recuperado_en`** = max(`detectado_en`, el
  instante de causa: `located_at` de la muestra con que volvió, o el evento que
  sacó a la unidad: reasignación, otro viaje, cambio de enlace o de estado).
- **Reconciliación:** la primera pasada al arrancar compara lo guardado con lo real
  y publica la transición faltante. Un viaje terminal no publica nada: su estado
  se descarta y `operacion` cierra la condición.
- **Despliegue:** el relay consulta `outbox` sin calificar, así que `cmd/migrate`
  fija `search_path` del rol. Primero se despliega `procesamiento` y el fanout;
  después se reinicia `catalogos` para que republique ambos parámetros.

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
unidad (DEC-163 #8). La serie sigue estricta: una muestra anterior al enlace queda
sin unidad. La posición actual de la unidad sí se repone ahí (ver «Posición actual»).

**Retención.** Estas tres tablas son estado, no serie: no entran a la purga de 90
días de `posicion`. Solo guardan identificadores, vigencias, `number` y `vin`; no
guardan posiciones.

**Solo enlace y unidad (sin respaldo).** La atribución es únicamente por el enlace
y la unidad vigentes en `located_at`. La tabla `dispositivo_gps` (carga manual de
la demo) se retiró en la migración `0007`: un evento de enlace aún no recibido
dejaba el vehículo "sin enlace" y la muestra caía a una unidad que `reatribuir`
no corrige después. Ahora esa muestra queda sin unidad (`gps_id` nulo) y
`reatribuir` la completa cuando llega el evento. La demo local siembra
`enlace_motive` y `unidad_estado` (`docs/cargar-correspondencia-local.md`).

**Descarte de eventos inválidos.** Un payload inválido o un tipo sin proyección no
se arregla reintentando, y con `MaxAckPending: 1` cada reintento detiene `viaje.*`.
`platform-go/bus` no distingue errores permanentes (todo error se reintenta hasta
`MaxIntentos` y va a cuarentena), así que `Suscribir` los acusa con un `slog.Error`
con `tipo`, `evento_id` y motivo, sin payload. No quedan en cuarentena: el log es el
único rastro. Aplica también a `viaje.*` (antes iban a cuarentena tras los intentos).
Solo se acusan el payload malformado y el tipo sin proyección. Un **estado de viaje
fuera del contrato** (`ErrEstadoFueraDeContrato`) y cualquier error de base o
`ErrViajeDesconocido` se devuelven: el bus los reintenta y, agotados los intentos,
los manda a cuarentena, donde se pueden reproducir al actualizar el servicio.

**Barrido de muestras sin unidad.** `Resolver` corre fuera de la transacción del
insert, así que un evento de enlace o de unidad que confirma entre las dos deja
una muestra sin unidad que `reatribuir` no ve. Al final de cada ciclo del polling,
`Almacen.Barrer` completa `unidad_id` de las muestras sin unidad recibidas en los
últimos `VentanaBarrido` (15 min) con `unidad_en`: idempotente, no reescribe lo
atribuido y no toca `posicion_actual`, que se corrige cuando el polling repite o
renueva la muestra (DT-38) o cuando llega un evento (ver «Posición actual»). Actualiza una sola tabla, sin unir `posicion` consigo
misma: con la autounión y estadísticas viejas el planificador elegía un nested
loop que llamaba a `unidad_en` por cada par de muestras sin unidad (7,091
muestras tardaron 31 min, DEC-176). Ahora el costo es lineal y la ventana de
15 min usa `posicion_received_at_idx`. `unidad_en` debe seguir siendo `STABLE`:
`Barrer` depende de ello y una prueba lo exige. Un fallo del barrido se loguea y
no detiene el polling.

**Costo de `reatribuir`.** Corre en la transacción del mensaje y, con el durable
único, detiene `viaje.*` mientras dura. Solo recorre las muestras sin unidad dentro
de alguna vigencia de enlace de ese vehículo. Medido en Postgres local: 300 000
muestras de un vehículo, 9,4 s la primera vez; republicar sobre historia ya
atribuida, 62 ms. No lleva tope por lote porque lo que sobrara no tendría un
evento posterior que lo completara. Si en producción el primer relleno resulta
largo, sacarlo de la transacción del mensaje.

### Nota de despliegue (cambio de filtros del durable)

El durable `procesamiento` ya existe en NATS con filtro solo de `viaje.*`. Ampliar
sus filtros actualiza el consumidor en su lugar, pero **no reentrega** lo publicado
antes, y una réplica con el código viejo manda los tipos nuevos a cuarentena
(`ErrTipoNoSoportado`). Orden obligatorio:

1. Migraciones (`0005` a `0007`).
2. `tracking` con los filtros nuevos. **Una sola réplica durante este despliegue**
   (o recreación, no rolling): dos versiones conviviendo se pisan los filtros.
3. `catalogos` y `operacion` publicando los eventos nuevos.
4. Reiniciar `catalogos` y `operacion` después, para que republiquen el estado
   vigente (enlaces y unidades) que `tracking` no vio. Verificar que cada vehículo
   con enlace en `catalogos` tenga fila en `enlace_motive`. La republicación
   masiva con el polling activo ya no es un riesgo de pérdida: lo que la carrera
   deje sin unidad, el barrido lo completa en el siguiente ciclo.

### Límite conocido: viaje y cliente se resuelven al recibir

La unidad se resuelve en `located_at`, pero el viaje y el cliente se resuelven al
recibir la muestra (`ViajeEnCurso` de esa unidad), como antes del enlace. Una
muestra tardía puede recibir el viaje en curso actual de su unidad aunque
pertenezca a uno anterior. Resolver el viaje por tiempo es trabajo aparte.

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

## Posición actual y dirección (E2-T13, DEC-165)

**Regla de posición actual (DEC-165 #4).** La `posicion_actual` de una unidad es la
**última muestra del vehículo de Motive que la unidad tiene vigente ahora**, aunque
esa muestra sea anterior al enlace o no tenga unidad en la serie. «Vigente ahora» es
el último estado de la unidad (activo) más un enlace abierto de su vehículo del
catálogo, y `unidad_en` debe devolver esa misma unidad (un vehículo en disputa entre
dos unidades solo cuenta para la que gana). La serie `posicion` NO se reescribe: su
regla de DEC-163 sigue (muestra anterior al enlace = sin unidad, en la serie y en la
traza del viaje).

La fila se repone (`reponerPosicionActual`) en tres momentos: al llegar `enlace_motive.cambiado`
(para cada unidad que ha tenido ese vehículo), al llegar `unidad.cambiada` (para esa
unidad) y en cada muestra que registra el polling (también si es repetida): la
unidad vigente del vehículo recibe su última muestra. Es idempotente y nunca
retrocede el `located_at` de una fila del mismo vehículo. **La reposición deja
`viaje_id` y `cliente_id` en `NULL`**: una muestra que puede tener días no es «del
viaje en curso ahora», y nada los lee para autorizar (el tenant del cliente sale de
`unidad_viaje`). Lo que sí los estampa es la ingesta de una muestra nueva atribuida
a la unidad (DT-38), como antes. `viaje.*` no repone.

**Límite conocido.** Cuando una unidad suelta un vehículo y otra unidad lo recupera
(por la regla de `unidad_en`), la recuperadora no tiene posición hasta el siguiente
ciclo del polling: soltar no repone.

**Cota de privacidad entre clientes (DEC-165 #4 más una cota entre clientes).** La
audiencia **Cliente** no ve una posición cuyo `located_at` cae dentro del servicio de
OTRO cliente de la misma unidad (`Almacen.PosicionDeOtroCliente`, sobre
`unidad_viaje`). La audiencia Interna no se filtra. Ventana de un viaje de otro
cliente (`cliente_id` distinto del tenant) para una unidad de su escolta vigente:
- inicia en `asignada_en` de esa unidad, **inclusivo**;
- si el viaje sigue en curso (`EN_EMBARQUE`, `EN_TRANSITO`, `EN_DESTINO`,
  `EN_DESCARGA`) no tiene fin: la ventana sigue **abierta**;
- si el viaje está en un estado terminal (`CERRADO`, `CANCELADO_*`), termina en su
  `estado_en`, **exclusivo**;
- un viaje que aún no sale (`ASIGNADO`, `APTO_PARA_SALIDA`, etc.) no cubre nada.

Se revisan dos unidades: la que se consulta y la que tenía el vehículo cuando se
tomó la muestra (`unidad_en` en `located_at`), para el caso del vehículo que pasa de
una unidad a otra. Si el servicio anterior fue del MISMO cliente, la posición se
muestra («Estacionado desde…»). Costo para el cliente: pierde esa leyenda cuando la
última muestra cae en el servicio de otro. Límites: solo conoce la escolta vigente
de cada viaje (una unidad retirada por reasignación ya no cuenta), y
`PATRULLA_EN_CAMINO` no está entre los estados en curso (misma definición que
`ViajeEnCurso`).

**Una unidad no muestra la posición de un vehículo que ya no es suyo (regla 2b).**
`posicion_actual` no admite DELETE, así que `Almacen.PosicionVigente` solo devuelve
la fila si su `(fuente, vehicle_id)` es el vehículo que la unidad tiene vigente
ahora; si no, `NoEncontrado` (la lista de posiciones del viaje la omite). Además la
escritura la respeta: una muestra atribuida a una unidad que hoy tiene otro vehículo
vigente no se proyecta a ella, y reponer reemplaza una fila de otro vehículo aunque
su `located_at` sea mayor. Consecuencias: enlace cerrado (quitado, baja del
vehículo) o unidad inactiva = sin posición actual; cambio de vehículo sin muestras
del nuevo = sin posición hasta que llegue la primera; un vehículo sin ninguna
muestra no deja fila. Se eligió filtrar al leer (con reposición al escribir) y no un
campo «vigente» en la fila porque el filtro no depende del orden de los eventos ni
de que alguien limpie la fila: se calcula siempre de la copia del enlace y del
roster.

**Dirección (DEC-165 #5).** Motive manda la dirección legible en
`current_location.current_location` (una cadena). `ingest` la extrae a
`PosicionNormalizada.Direccion` (recortada; nula si falta, es vacía o no es cadena,
sin descartar la posición) y se guarda en `direccion TEXT NULL` de `posicion` y
`posicion_actual` (migración `0008`, aditiva e idempotente; completa las filas
previas de `posicion_actual` desde su payload, no la serie). `listarPosicionesViaje` la devuelve en
`PosicionUnidad.direccion`: con audiencia Interna (los roles que ya leen
posiciones), el valor o `null`; con audiencia Cliente, **siempre `null`**. Es dato
sensible, igual que las coordenadas: no va a logs, errores ni métricas (hay una
prueba que captura los logs del polling). El payload crudo que se conserva en
`posicion` ya la contenía. `tracking` no calcula `movimiento`: lo calcula `bff` con
`estado_vehiculo` y `velocidad`, que la lectura sigue entregando.

**Límite de la fuente (DEC-166 #9).** Con el motor apagado, la API de posición
actual de Motive (`/v3/vehicle_locations`) deja de actualizar su posición y se queda
en el evento de apagado, aunque el gateway siga mandando un punto cada 5 minutos.
La posición actual de un vehículo estacionado es, por tanto, la del apagado
(`estado_vehiculo` `off`, 0 km/h) y puede ser de hace días; no es una señal perdida.

**Costo.** Cada muestra registrada suma unas tres consultas en la ruta común
(`unidad_en` de la ingesta, el vehículo vigente de la unidad y el upsert de
`posicion_actual`) y, si la unidad vigente cambió o la muestra no la tenía, la
reposición, que lee la última muestra del vehículo con
`posicion_vehiculo_located_idx`. La lectura del Cliente suma una consulta por unidad
(la cota entre clientes). La migración `0008` crea ese índice y completa solo
`posicion_actual` (pocas filas); **no** reescribe la serie: la dirección de las
muestras viejas de `posicion` queda `NULL` y las nuevas la traen.

## Canal caído (E2-T15, DEC-170 #3, #12 a #18)

`GET /api/v1/viajes/{id}/canal` (`obtenerCanalViaje`, contrato `tracer.56`). La
llama `bff` y solo atiende la audiencia Interna, con los mismos roles que las
posiciones; cualquier otra audiencia o rol recibe `403` (`401` sin token válido).
Se monta junto a las posiciones (mismo `JWKS_URL`).

- `404`: el viaje no existe en la proyección `unidad_viaje` (o el id no es UUID).
- `204`: viaje no afectado, o todavía sin ninguna consulta a Motive (sin información).
- `200`: `{"estado":"normal"}` o `{"estado":"caido","desde":"..."}`.
- `500`: no se pudo evaluar el canal; `bff` omite `canal` (DEC-170 #17d).

**Viaje afectado.** Un viaje en curso (`EN_EMBARQUE`, `EN_TRANSITO`, `EN_DESTINO`,
`EN_DESCARGA`) con al menos una unidad de su escolta cuyo viaje en curso
(`ViajeEnCurso`) es este y que tiene un vehículo de Motive vigente (haya o no
muestra). Es más estricto que «al menos una unidad con GPS enlazado» (DEC-170
#15): una unidad atribuida a otro viaje en curso no cuenta, y el viaje responde
`204` aunque la unidad figure en su escolta. Coincide con las posiciones y el
detector.

**Estado (global del proceso, un solo proveedor).** Caído solo si la **última
consulta a Motive falló**: error HTTP o paginación incompleta
(`SondeoExitoso.Fallido`, DEC-170 #18). Una consulta buena lo restablece. Un
fallo local al registrar una posición **no** cuenta: el instante del sondeo no
avanza (frena la detección, como en #49) y se escribe un Warn, pero la ruta no
responde `caido` por eso. Un apagado a medio ciclo tampoco cuenta. No hay señal de
silencio ni variable N: se retoma con webhooks (#18b).

**`desde`** es el reloj de la primera evaluación que vio la falla (la hace el
detector cada `SIN_SENAL_INTERVALO` y cada petición), no la hora de la última
muestra. Se conserva mientras siga caído y se descarta al volver a normal.

**Detector.** Con el canal caído no abre `SIN_SENAL` nuevas. Una condición ya
detectada se congela: no se reevalúa a la alza ni suma unidades sin evento, pero
sí se cierra con `recuperado` si la unidad reporta (DEC-170 #3, #14c); al volver el canal rige la regla de siempre. No publica
eventos nuevos.

**Límites.** El estado vive en memoria y se asume UNA instancia (igual que el
sondeo): tras reiniciar arranca en normal y `desde` se pierde. Sin
`MOTIVE_API_KEY` no hay polling y el canal nunca se reporta caído. Mientras no haya
habido ninguna consulta a Motive (antes del primer ciclo tras arrancar, o sin
`MOTIVE_API_KEY`) la ruta responde `204` en vez de `200 normal`: sin evidencia no se
afirma `normal` (DEC-170 #17c, ausente = «sin información»).

**499.** Si el cliente cancela la petición, `escribirError` responde `499` sin cuerpo
(y registra en Debug, no ERROR). El `499` no está declarado en el contrato de estas
rutas (`posiciones`, `canal`, `sin-enlazar`) y ningún cliente
debe leerlo, porque solo se escribe cuando el cliente ya cerró.

## Lectura de flota (DEC-179, `tracer.58`)

`GET /api/v1/flota/estado-vivo` (`listarEstadoVivoFlota`): los viajes en curso de un
alcance de clientes, cada uno con sus posiciones (la forma de `posiciones`, sin
`movimiento`: lo calcula `bff`) y `canal_afectado`, y el `canal` una sola vez.

- **Consulta:** `alcance` (`todos` | `clientes`, obligatorio), `cliente_id` repetido
  (máx. 150, UUID) y `cursor`. `todos` con `cliente_id`, `alcance` ausente o
  repetido, más de 150 ids, un id que no es UUID o un cursor que este servicio no
  emitió: `400`. `clientes` sin ids: `200` con `viajes` vacía, nunca «todos».
- **Páginas:** hasta 200 viajes por `viaje_id` ascendente (orden binario; sin `COLLATE`, ver `ViajesEnCurso`). Lee 201 y
  emite `cursor_siguiente` solo si existe el 201; la última página lleva `null`.
  El cursor es opaco (versión + CRC32 + UUID del último viaje devuelto), **no está
  firmado**: uno fabricado con formato válido solo reposiciona dentro del alcance que
  `bff` fija en cada petición.
- **Caché:** las posiciones y el aviso de canal de cada viaje salen de las cachés por
  viaje de DEC-176 #1 (`Lectura.Listar`, `LecturaCanal.Afectado`); la lista de viajes
  se lee siempre. Hasta 8 viajes en vuelo por petición.
- **Ids corruptos:** un `viaje_id` que no es UUID canónico (minúsculas, con guiones) o
  un `cliente_id` que no es UUID en la proyección **omite ese viaje** y no tumba la
  página: un `Error` por página con dos contadores (`viaje_id_invalido`,
  `cliente_id_invalido`), sin ids ni datos del viaje. El cursor sale del último viaje
  válido de la página. Si toda una página llena está corrupta, `500` genérico.
- **Canal:** el estado global se consulta una vez y solo si algún viaje es afectado.
  **`canal` ausente con viajes afectados significa «sin información» (aún no hubo
  ciclo de sondeo), no «normal»** (DEC-170 #17c; `bff`: ausente = «sin información»).
  El contrato dice que con afectados `canal` va siempre presente: el texto del
  contrato se corrige en un PR aparte; el código no inventa `normal` sin evidencia.
- **Confianza:** `alcance=todos` exige rol `administrador` o `jefe_operativo`
  (`rolesAlcanceGlobalFlota`, la misma lista cerrada de `rolesAlcanceGlobal` de `bff`);
  monitorista, supervisor y coordinador reciben `403`, antes de validar la consulta.
  `alcance=clientes` y `cliente_id` se aceptan sin verificarlos: este servicio no
  conoce «mis clientes» y no puede comprobar que el token posea esos ids; lo fija
  `bff`. La ruta se monta con `JWKS_URL` y exige JWT, pero **no publicarla por el
  gateway público es responsabilidad de la infraestructura**: este binario tiene un
  solo servidor y no distingue por dónde llegó la petición. `direccion` nunca se
  escribe en logs.
- **Costo:** en caché fría son unas 8 consultas por viaje (medido con 100 viajes de
  una unidad, local: ~830 en total, ~83 ms), con hasta 8 viajes en vuelo; el pool de
  este servicio no fija máximo (default de pgx: `max(4, NumCPU)`). La versión de las
  cachés sube con cada ciclo de polling y cada evento, así que la caché sirve entre
  usuarios y casi nunca al mismo usuario entre refrescos.

## Lectura de posiciones por viaje

`GET /api/v1/viajes/{id}/posiciones` (`listarPosicionesViaje`, contrato
`procesamiento.yaml` de `tracer.54`). La llama `bff`; acepta las audiencias Interno y
Cliente (DEC-159 #16.13).

- Viaje que no existe en la proyección `unidad_viaje`: `404`.
- Viaje fuera de curso (no está en `EN_EMBARQUE`, `EN_TRANSITO`, `EN_DESTINO` ni
  `EN_DESCARGA`): `200` con `posiciones: []`.
- Viaje en curso: la `posicion_actual` de cada unidad de la escolta vigente, en el
  orden de la escolta, solo si el viaje en curso de esa unidad es este mismo
  (misma regla que la atribución). Las unidades sin posición se omiten.
- `rumbo` y `velocidad` van `null` si el proveedor no los entrega; `0` es un valor.
  `direccion` solo con audiencia Interna (con Cliente, siempre `null`). Nunca salen
  `vehicle_id`, `gps_id` ni el payload. No hay campo de frescura: el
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
  coincide, la respuesta es la Interna sin la dirección (`null`) y sin las
  posiciones tomadas en el servicio de otro cliente; `bff` la mapea a la forma del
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

## Caché de las lecturas del mapa (DEC-176 #1)

`posiciones` (solo audiencia Interna) y `canal` guardan por viaje lo que leen de la
base. Las peticiones del mismo viaje comparten una lectura. Una entrada vale
mientras no cambie la **versión de datos** del proceso y no pasen 15 s
(`IntervaloPollingMeta`). La versión sube al terminar cada ciclo de polling y con
cada evento aplicado de `viaje.*`, del enlace o del roster. La caché va siempre
activa y no tiene variables de entorno.

- **Cliente no usa la caché:** la entrada Interna trae la dirección y no pasa por la
  cota entre clientes.
- **Canal:** solo se guarda si el viaje está afectado. El estado global del canal
  (`caido`, `desde`, sin ciclo) se evalúa en cada petición.
- **Errores:** no se guardan. Un `404` vuelve a leer.
- **Llenado lento:** la lectura que llena una entrada tiene su propio plazo de 3 s.
  Si vence y a la petición le queda tiempo, reintenta con espera exponencial y
  jitter: hasta 15 intentos, cada espera con techo de 3 s, recalculando versión y
  llave en cada intento. El `ctx` de la petición corta el ciclo, también a mitad de
  una espera (DEC-176 #1).
- **Retrasos aceptados por el Lead (DEC-176 #1):** las posiciones de un ciclo de
  polling se ven al cerrarlo (~0.3 s con 200 vehículos), y una vigencia sin evento
  se ve dentro del tope de 15 s.
- **Varias réplicas:** cada una lleva su propia versión. Una réplica que no recibió
  el evento sirve lo anterior hasta 15 s. Lo mismo pasa con una vigencia de enlace o
  de unidad que empieza o termina con el reloj, sin evento.

## Ramas

`pf-proc-m` (main) / `pf-proc-d` (desarrollo) / `pf-proc-q` (QA), según
`docs/arquitectura/repo-convention.md`. El trabajo entra por rama `feat/`,
`fix/` o `chore/` con PR hacia `pf-proc-d`.

## Repo público

Este repositorio es **público**: no se commitean secretos, credenciales,
cadenas de conexión ni payloads reales de Motive (ni de ningún proveedor).
Los ejemplos y pruebas usan datos ficticios.
