# CHANGELOG — pf-svc-procesamiento

## 2026:12:29 13:40 — Sube `pf-pkg-platform-go` a `v0.1.20` y revisa el emisor del JWT con `JWT_ISSUER` (E4-T12, DEC-188 #2)

**Resumen:** `tracking` verifica mejor el access token de Cognito que le reenvía `bff`. Con la plataforma `v0.1.20`, `auth` rechaza siempre un token con `token_use` distinto de `access`, así que el ID token de Cognito ya no pasa. Además, si está `JWT_ISSUER`, la lectura exige ese `iss`. Sin la variable el servicio arranca igual, no revisa el `iss` y lo avisa una vez en el log: hoy `argos-dev` no la tiene.

**Cambios:**
- `go.mod`, `go.sum`: plataforma `v0.1.19` a `v0.1.20`. Ningún otro módulo `AI27-Tech` cambia. `github.com/golang-jwt/jwt/v5` (misma `v5.3.1`) pasa de indirecta a directa porque la usa la prueba para firmar tokens.
- `cmd/tracking/main.go`: nueva `nuevoVerificador`, que pasa `auth.ConEmisor(JWT_ISSUER)` si la variable trae valor y avisa si no. No usa `auth.ConTokenUseAccess`: Keycloak en local no emite `token_use` y se rechazaría todo.
- `cmd/tracking/verificador_test.go`: tokens RS256 firmados contra un JWKS de prueba. Con `JWT_ISSUER` acepta el `iss` correcto y rechaza otro; con y sin `JWT_ISSUER` rechaza el ID token (`token_use=id`); sin `JWT_ISSUER` acepta el token sin `token_use`. Comprobado por mutación: sin `ConEmisor` falla el caso de otro emisor.
- `README.md`: `JWT_ISSUER` en las tablas de variables.

**Pendiente:** volver `JWT_ISSUER` obligatoria cuando infraestructura la agregue a los despliegues.

**Archivos modificados:**
- `go.mod`, `go.sum`
- `cmd/tracking/main.go`, `cmd/tracking/verificador_test.go`
- `README.md`, `CHANGELOG.md`

## 2026:12:22 23:00 — `pf-svc-procesamiento` cierra la audiencia Cliente en `listarPosicionesViaje` (DEC-172 #5)

**Resumen:** la audiencia Cliente deja de leer posiciones: `GET /api/v1/viajes/{id}/posiciones` le responde `403` Prohibido (mismo error que un rol interno sin facultad), exista o no el viaje. DEC-172 #1 y #5: la posición de la escolta no llega al cliente. Es preexistente y urgente: `pf-proc-d` seguía sirviéndola. `canal` y `flota/estado-vivo` ya eran solo Interna y no cambian; las pruebas ya cubrían el `403` de Cliente en ambas.

**Cambios:**
- `procesamiento/lectura.go`: `listar` solo admite audiencia Interna con rol de `rolesConPosiciones`. Se elimina `ListarDeCliente`, el parámetro `interna` de `posicionesDe` y la rama de la cota entre clientes.
- `procesamiento/almacen.go`: se elimina `Almacen.PosicionDeOtroCliente` (solo la usaba la ruta Cliente; verificado con `git grep`).
- Pruebas: Cliente da `403` en cada caso de `TestLecturaPosiciones` (dueño, ajeno, viaje inexistente, id no UUID, sin tenant, rol de la lista con audiencia Cliente), en `TestLecturaDePuntaAPunta` y en `TestDireccionSoloParaAudienciaInterna`. Nueva `TestLecturaClienteProhibidoSinConsultar`: mismo cuerpo exista o no el viaje y sin consultar la proyección. Interna sin cambios. Se quitan las pruebas de la ruta Cliente (`TestListarDeCliente*`, cota entre clientes, `404` igual para ajeno e inexistente); `aislamiento_clientes_integration_test.go` pasa a `viaje_sembrar_integration_test.go` y conserva solo `viajeDe`, que usa la detección de sin señal.
- `README.md`: la lectura, la dirección, el costo y la caché dejan de describir a Cliente.

**No cambia:** el contrato. `procesamiento.yaml` de `tracer.58` aún documenta la audiencia Cliente en `listarPosicionesViaje` (cabecera, descripción de la operación y `PosicionUnidad.direccion`); requiere una corrección de contrato aparte.

**Dependencia:** `pf-svc-bff` deja de llamar a `procesamiento` para el cliente en su propio PR. Este recorte es el candado del servidor y no depende del `bff`.

**Condición de promoción:** `pf-proc-d` lleva la lectura de la flota (#72) y el freeze `tracer.58` (#74), retenidos de `-q` por DT-45. Este repo no va a `-q` hasta que Daniel confirme por escrito que ningún listener ni grupo de seguridad enruta tráfico de usuarios hacia `tracking`; este PR queda retenido con el resto.

**Archivos modificados:**
- `procesamiento/lectura.go`, `procesamiento/almacen.go`
- `procesamiento/lectura_test.go`, `procesamiento/lectura_integration_test.go`, `procesamiento/posicion_actual_integration_test.go`, `procesamiento/cache_test.go`
- `procesamiento/viaje_sembrar_integration_test.go` (antes `aislamiento_clientes_integration_test.go`)
- `README.md`, `CHANGELOG.md`

## 2026:12:22 16:00 — Sube `pf-pkg-platform-go` a `v0.1.19`: HTTPS opcional con `HTTPS_ENABLED=true` (DEC-186)

**Resumen:** plataforma `v0.1.19` (tag sobre `38a1626` de `pf-platform-m`) hace que `server` sirva HTTPS cuando `HTTPS_ENABLED=true`, con certificado autofirmado en memoria y TLS 1.2 como mínimo. Sin la variable todo sigue en HTTP, así que este bump no cambia nada hasta que infraestructura la active. Sin cambios de código.

**Cambios:**
- `go.mod`, `go.sum`: plataforma `v0.1.17` a `v0.1.19`. `go mod tidy` no movió ningún otro módulo.
- Sin renombres de constantes de enum: `go build ./...` limpio justo tras `go get`.

**Para infraestructura (DEC-186):**
- Con `HTTPS_ENABLED=true` el servicio sirve HTTPS autofirmado; el ALB termina TLS con su certificado y vuelve a cifrar hacia la tarea.
- Las llamadas entre servicios van por el listener interno `:9443` del ALB, no por Service Connect. Por eso las variables `*_BASE_URL` deben ser `https://` al nombre del listener (las configura infraestructura).
- El health check debe ir por HTTPS sin validar el certificado: `curl -fsk https://…/ready`.

**Archivos modificados:**
- `go.mod`
- `go.sum`
- `CHANGELOG.md`

## 2026:12:22 22:00

**Resumen:** el contrato `api-client-go` pasa del pin de desarrollo del PR #72 al freeze publicado `v0.1.0-tracer.58` (DEC-185).

**Cambios:**
- `go.mod`, `go.sum`: `api-client-go` de `v0.1.0-tracer.20.0.20261222182427-968502584a77` (pseudo-versión del SHA `968502584a77`, canal dev) a `v0.1.0-tracer.58` (tags sobre `a458f18` de `pf-contracts-m`). Sin cambios de código ni cascada de otros módulos AI27.

**Condición de promoción:** este servicio no se promueve a `-q` hasta que Daniel confirme por escrito que ningún listener ni grupo de seguridad enruta tráfico de usuarios hacia `tracking` (DT-45; `docs/arquitectura-aws/handoff-daniel-tracking.md` §7 del workspace). La lectura de la flota confía en la red para el alcance de `alcance=clientes`.

## 2026:12:22 21:00

**Resumen:** revisión semántica del PR #72 (lectura de flota): `alcance=todos` solo para roles globales, ids corruptos ya no tumban la página ni producen pánico, y se nombra el desvío de `canal` respecto del texto del contrato.

**Cambios:**
- `procesamiento/flota.go`: `alcance=todos` exige rol `administrador` o `jefe_operativo` (`rolesAlcanceGlobalFlota`, misma lista cerrada que `rolesAlcanceGlobal` de `bff`); monitorista, supervisor y coordinador reciben `403`, antes de validar. `alcance=clientes` con ids que el token no posee no se puede verificar aquí (no hay «mis clientes»): queda a `bff` y a la red.
- `procesamiento/flota.go`: `codificarCursorFlota` recibe un `uuid.UUID` ya validado; se elimina `uuid.MustParse` (pánico con un `viaje_id` no UUID en la página 201+). Un `viaje_id` no canónico o un `cliente_id` que no es UUID en la proyección **omite ese viaje**, registra un `Error` por página con contadores (sin ids ni datos del viaje) y el cursor sale del último viaje válido. Página llena enteramente corrupta: `500` genérico.
- `procesamiento/asignacion.go`: `ViajesEnCurso` sin `COLLATE "C"`. La columna es `TEXT`, pero para UUID canónicos en minúsculas el orden es el mismo en `C`, `en_US` e ICU (0 diferencias en 200 000 ids aleatorios), así que el `COLLATE` no cambiaba ningún resultado y obligaba a ordenar en memoria en vez de recorrer el índice parcial. Los ids no canónicos se omiten antes de servir.
- `README.md`: ids corruptos, canal ausente, modelo de confianza por rol y costo.

**Desvío del contrato que se mantiene (a propósito):** con viajes afectados y **sin ciclo de sondeo todavía** (arranque, o sin `MOTIVE_API_KEY`), `canal` se **omite**. El contrato `procesamiento.yaml` dice «SIEMPRE presente» en ese caso; DEC-170 #17(c) y `bff` dicen que ausente es «sin información». **Ausente no significa normal**: sin evidencia no se emite `normal`. El texto del contrato se corrige en un PR aparte de `pf-pkg-contracts`. El frontend debe leer `canal_afectado && !canal` como «sin información».

**Pruebas:** por rol (`TestFlotaAlcanceTodosSoloRolesGlobales`), ids corruptos con último viaje corrupto (`TestFlotaCursorConUltimoViajeCorrupto`, `TestFlotaIdsCorruptosContraLaBase`), canal ausente no es normal, lista de clientes vacía contra la base con viajes presentes, orden con ids mezclados bajo colación por defecto e ICU, y `TestFlotaDireccionNuncaVaAlLog` ahora pasa por la `Lectura` real con posiciones y dirección.

**Archivos modificados:**
- `CHANGELOG.md`, `README.md`, `procesamiento/asignacion.go`, `procesamiento/flota.go`, `procesamiento/flota_test.go`, `procesamiento/flota_integration_test.go`, `procesamiento/lectura_test.go`

## 2026:12:22 19:00

**Resumen:** lectura de flota para el mapa del panel: `GET /api/v1/flota/estado-vivo` (`listarEstadoVivoFlota`, contrato `tracer.58`, DEC-179). Devuelve los viajes en curso de un alcance de clientes con sus posiciones y `canal_afectado`, y el `canal` una vez. Adopta el contrato por el canal `dev`.

**Cambios:**
- `go.mod`, `go.sum`: `api-client-go` por SHA `968502584a77` (pseudo-versión `v0.1.0-tracer.20.0.20261222182427-968502584a77`). Pin de desarrollo: hay que pasarlo al freeze `v0.1.0-tracer.58` cuando se publique y antes de promover. Sin cascada de otros módulos AI27.
- `procesamiento/flota.go` (nuevo): `LecturaFlota`, validación de la consulta, cursor opaco versionado con CRC32 y lectura por páginas de 200 (lee 201). Reutiliza las cachés por viaje de posiciones y canal (DEC-176 #1).
- `procesamiento/asignacion.go`: `ProyeccionAsignacion.ViajesEnCurso` (alcance, orden y cursor por `viaje_id`).
- `procesamiento/canal.go`: `LecturaCanal.Afectado` (la lectura cacheada que ya usaba `obtener`) y `EstadoCanal.senal`, compartidos con la flota. Sin cambio de comportamiento.
- `cmd/tracking/main.go`: monta la ruta junto a las demás, detrás de `JWKS_URL`.
- `README.md`: sección «Lectura de flota».
- Pruebas: `procesamiento/flota_test.go`, `procesamiento/flota_integration_test.go` (Postgres), `cmd/tracking/main_test.go`.

**Notas:** el cursor no está firmado (la descripción del PR #202 de contratos lo pedía firmado o cifrado; un fabricado válido solo reposiciona dentro del alcance ya autorizado). Que la ruta no salga por el gateway público no se puede probar desde este repo.

**Archivos modificados:**
- `go.mod`, `go.sum`, `README.md`, `CHANGELOG.md`, `cmd/tracking/main.go`, `cmd/tracking/main_test.go`, `procesamiento/asignacion.go`, `procesamiento/canal.go`, `procesamiento/flota.go`, `procesamiento/flota_test.go`, `procesamiento/flota_integration_test.go`

## 2026:12:21 12:00

**Resumen:** README al estado real de `pf-proc-d`. Estaba al día en la mayoría de las secciones, pero la introducción no mencionaba el canal (`tracer.56`), la purga ni la caché, la tabla de estructura no listaba `cmd/migrate` ni las migraciones `0008` y `0009`, y el costo de `Barrer` seguía en la forma anterior a DEC-176.

**Cambios:**
- `README.md`: introducción con contratos y pins vigentes; estructura (`cmd/migrate`, `internal/dbtest`, `docs`, migraciones `0008` y `0009`); descripción de la CI (`arch-test` `v0.1.12`, `-p 1`, sin pruebas saltadas); workers que arranca el modo con módulos; filtro de SNS que debe cubrir los siete tipos; variables `JWKS_URL`, `JWT_AUDIENCIA_ESPERADA`, `HTTP_ADDR`, `SERVICE_NAME`, `OTEL_EXPORTER_URL` y `DB_ADMIN_URL`; retención y purga diaria; `Barrer` sin autounión.
- `CHANGELOG.md`: esta entrada.

**Archivos modificados:**
- `README.md`, `CHANGELOG.md`

## 2026:12:18 11:30

**Resumen:** `tracking` elige el transporte del bus con `BUS_DRIVER` (`nats` por defecto, `aws` o `memory`) usando `bus/driver` de plataforma (E0-T13). Con `aws`, el outbox y el consumidor `procesamiento` van por SNS FIFO y SQS FIFO, **sin Redis**: tracking no difunde a las réplicas y abre el bus con `SinDifusion()`. Sin `BUS_DRIVER` todo igual: NATS y `NATS_URL`. Sube `pf-pkg-platform-go` de `v0.1.13` a `v0.1.17`.

**Cambios:**
- `cmd/tracking/main.go`: `busdriver.Abrir(..., SinDifusion())` reemplaza a `natsbus.Conectar` y `natsbus.Nuevo`; `construirWorkers` recibe los `Puertos` (el `Publisher` alimenta el relay del outbox y el `Subscriber` el consumidor). El modo «con módulos» ya no depende solo de `NATS_URL`: `busConfigurado` lo reconoce por `NATS_URL` con el driver por defecto o por `BUS_DRIVER=aws|memory`. Definir solo la base o solo el bus sigue siendo error de arranque, con un mensaje que nombra las dos formas.
- `cmd/tracking/main.go`: `abrirBus(ctx, getenv)` agrupa la apertura del bus durable (`SinDifusion`) para probarla.
- `cmd/tracking/main_test.go`: `TestBusConfigurado`, `TestAbrirBusEsSoloDurable`, `TestAbrirBusAWSNoPideRedisPeroListaLoDemas` y `TestAbrirBusNATSMalFormadaNoFiltraLaClave` (una `NATS_URL` mal formada con comillas en la clave no vuelve en el error).
- `README.md`: variables nuevas, y que tracking no usa Redis.
- `go.mod`, `go.sum`: plataforma `v0.1.17` (trae el SDK de AWS).

**Cambios de comportamiento al configurar el bus (documentados a propósito):**
- `BUS_DRIVER=aws` o `memory` **sin** `DB_PROCESAMIENTO_URL` ahora falla como «configuración parcial». Antes, sin `NATS_URL`, tracking arrancaba standalone.
- `BUS_DRIVER=aws` con `NATS_URL` definida ignora `NATS_URL` sin avisar.
- `BUS_DRIVER=memory` con base de datos solo deja un `WARN`: el outbox marcaría como publicado lo que nunca sale del proceso. Es para desarrollo y pruebas.
- El texto del error de conexión pasa de `no se pudo conectar a NATS` a `abrir el bus: conectar al bus: ...`, sin la URL ni la clave, aunque la URL esté mal formada (lo garantiza `pf-pkg-platform-go` v0.1.17: `url.Parse` cita la URL escapada y antes de esa versión una clave con comillas, barras o caracteres invisibles volvía en el error).

**Variables con `BUS_DRIVER=aws`:** `BUS_AWS_TEMA_AMPLIA`, `BUS_AWS_TEMA_RESTRINGIDA` y `BUS_AWS_COLAS`, con una sola cola: `procesamiento` (superficie amplia; tipos `viaje.creado`, `viaje.estado_cambiado`, `viaje.asignado`, `viaje.reasignado`, `enlace_motive.cambiado`, `unidad.cambiada`, `parametro.cambiado`; ese filtro de SNS no debe ser más estrecho). `posicion.normalizada` no se usa (ADR 40). **Contrato con la infraestructura:** si la política de filtro de SNS es más estrecha que esos siete tipos, tracking no se entera: el consumidor sigue sano, la DLQ no recibe nada y las proyecciones quedan viejas. Si es más ancha, el adaptador borra el sobrante sin entregarlo. Credenciales y región, por la cadena estándar de AWS.

**Cómo se probó:**
- `go build`, `go vet`, `gofmt`, `go test ./cmd/...` en verde.
- Arranque real: tracking compilado para linux/arm64 con `BUS_DRIVER=aws` contra Postgres (con `cmd/migrate`), moto y el emisor de JWKS, **sin Redis**: `/ready` 200 con `db_procesamiento`, `bus-durable:procesamiento`, `outbox-relay:procesamiento`, `purga-posiciones` y `sin-senal-detector` en `ok`.
- Errores de arranque legibles: solo la base sin bus; `aws` sin variables (las lista en orden); `aws` sin la cola `procesamiento` (`suscribir proyecciones: sin cola o DLQ configuradas para el consumidor "procesamiento"`). Ninguno repite una URL.
- No probado: entrega de un evento por SNS y SQS hasta una proyección (el arranque solo comprueba que el consumidor esté suscrito), ni SNS y SQS reales (esperan a E0-T11 y E0-T12).

## 2026:12:15 15:45

**Resumen:** la proyección de asignación sube la versión de la caché del mapa también con un evento duplicado, como ya lo hacía la del enlace (revisión del Lead en la promoción #67, DEC-176 #1).

**Cambios:**
- `procesamiento/asignacion.go`: la rama `inbox.ErrYaProcesado` de `Aplicar` sube la versión antes de salir. Si un commit se aplicó pero su respuesta se perdió, `Aplicar` devolvió error sin subirla y la reentrega entraba por esa rama. En ese caso `posiciones` y `canal` podían servir datos previos hasta el siguiente ciclo de polling o el tope de 15 s. En un duplicado normal cuesta una relectura.
- `procesamiento/asignacion_integration_test.go`: `TestProyeccionDuplicadoSubeLaVersion`, que falla si el duplicado sale sin subir la versión.

**Archivos modificados:**
- `procesamiento/asignacion.go`, `procesamiento/asignacion_integration_test.go`, `CHANGELOG.md`

## 2026:12:15 12:30

**Resumen:** `Barrer` ya no puede volverse cuadrático. Con estadísticas viejas, su `UPDATE ... FROM` unía `posicion` consigo misma con un nested loop y llamaba a `unidad_en` por cada par de muestras sin unidad; en la prueba de carga, 7,091 muestras tardaron 31 min al 100 % de CPU de la base (DEC-176).

**Cambios:**
- `procesamiento/almacen.go`: `Barrer` actualiza una sola tabla, sin autounión. Llama a `unidad_en` una vez por muestra candidata (filtro) y otra por cada muestra que completa (`SET`), con el mismo valor por ser `STABLE`. Mismo resultado: solo completa `unidad_id` nulo dentro de `VentanaBarrido`.
- Pruebas: `TestBarridoRespetaAtribuidasYVentana` agrega una muestra de un vehículo sin enlace dentro de la ventana, que debe quedar sin unidad y sin contarse; `TestMigracionesIdempotentesYPrivilegios` exige que `unidad_en` siga siendo `STABLE`, porque `Barrer` depende de ello.

**Medido** (Postgres 17 local, 20 vehículos sin enlace, sin `ANALYZE` tras insertar):
- 500 muestras sin unidad: 1,844 ms (nested loop de 500 × 500) → 4 ms.
- 2,000 muestras: 15.8 ms → 14.5 ms; con estas estadísticas el planificador ya no eligió el nested loop. La forma anterior dependía del plan; la nueva no tiene unión que planear.
- No hace falta un índice nuevo: con 172,800 muestras viejas sin unidad, la ventana de 15 min usa `posicion_received_at_idx` (4 ms).

**Archivos modificados:**
- `procesamiento/almacen.go`, `procesamiento/enlace_integration_test.go`, `procesamiento/almacen_integration_test.go`, `CHANGELOG.md`

## 2026:12:15 12:00

**Resumen:** dos consultas calientes de `procesamiento` dejan de crecer con la historia y bajan de costo, sin cambio de comportamiento (DEC-176). `ViajeEnCurso` la usan el mapa, el canal, el detector de `SIN_SENAL` y la ingesta; `unidad_en` por llamada suelta, el mapa, el canal y la ingesta.

**Cambios:**
- `migrations/procesamiento/0005_enlace_unidad.sql`: `unidad_en` pasa de `LANGUAGE sql` a `plpgsql` con el mismo cuerpo. Una función SQL escalar con `FROM` no se incrusta en la consulta que la llama y PostgreSQL 17 la vuelve a planear en cada llamada; plpgsql guarda el plan por conexión. Gana en llamadas sueltas; en bloque (`Barrer`, reatribución) queda igual, y en PostgreSQL 18 no gana (allí plpgsql queda 5 a 8 % más lenta en bloque). La versión de Aurora sigue abierta (DEC-176 #3).
- `migrations/procesamiento/0003_unidad_viaje.sql`: índice parcial `unidad_viaje_en_curso_idx` (`viaje_id`, solo viajes en curso). La proyección conserva los viajes terminados, así que `ViajeEnCurso` y el detector recorrían la tabla completa.
- `procesamiento/asignacion.go`, `procesamiento/sinsenal.go`: `ViajeEnCurso` y la lista de viajes del detector escriben los estados en curso como literal (`estadosEnCursoSQL`, generado de `estadosEnCurso`), para que también el plan genérico use el índice.
- `procesamiento/indice_en_curso_test.go` (nuevo): falla si el predicado del índice deja de coincidir con `estadosEnCurso`.

**Medido** (Postgres 17 local, 100 viajes en curso más 12,000 terminados, 200 vehículos enlazados):
- `ViajeEnCurso` por el código real (pgx): 1.14 ms → 0.15 ms por llamada. El índice hace casi toda la mejora (0.20 ms con los estados todavía como parámetro).
- Lista del detector: 1.07 ms → 0.04 ms (`EXPLAIN ANALYZE`, plan genérico).
- `unidad_en`: 0.24 ms → 0.11 ms por llamada (`pgbench`, preparado); en la base de la prueba de carga, 0.66 ms → 0.23 ms. Mismo resultado para los 200 vehículos.

**Al mantener:** editar el predicado de `unidad_viaje_en_curso_idx` no cambia el índice en una base que ya lo tiene (`IF NOT EXISTS`); hay que renombrarlo. La prueba nueva lo recuerda en su mensaje.

**Fuera de alcance:** `PosicionDeOtroCliente` (ruta Cliente) sigue uniendo contra toda la proyección; el índice GIN `unidad_viaje_unidades_idx` no lo usa ninguna consulta (`= ANY` no es operador de GIN).

**Archivos modificados:**
- `migrations/procesamiento/0003_unidad_viaje.sql`, `migrations/procesamiento/0005_enlace_unidad.sql`, `procesamiento/asignacion.go`, `procesamiento/sinsenal.go`, `procesamiento/indice_en_curso_test.go`, `CHANGELOG.md`

## 2026:12:15 11:58

**Resumen:** caché por viaje de las dos lecturas del mapa del panel (`posiciones` y `canal`), invalidada por versión de datos (DEC-176 #1), sin TTL de producto ni variables de entorno. La prueba de carga del workspace midió que la lectura de posiciones es el 87 % del tiempo de la base a 5× del pico, porque se recalcula por cada usuario aunque los datos no cambien.

**Cambios:**
- `procesamiento/cache.go` (nuevo): `viajeCache[T]`. Una entrada vale mientras la versión sea la misma con la que se llenó y no pasen 15 s (`IntervaloPollingMeta`) desde la lectura. Una sola lectura por viaje y versión con `singleflight.DoChan`; el llenado usa `context.WithoutCancel` con plazo propio de 3 s, mayor que el presupuesto de 2 s del bff, y cada petición espera con su `ctx`. Así, con la base lenta, el bff corta primero y la petición sale como cancelación (499), igual que sin caché. No guarda errores. Al llenar desaloja las entradas vencidas.
- `procesamiento/lectura.go`: `Listar` (Interna) sale de la caché. `ListarDeCliente` no la usa.
- `procesamiento/canal.go`: se guarda solo si el viaje está afectado (`Viaje`, `ViajeEnCurso` por unidad, `TieneGPSEnlazado`). `Canal.Estado` se sigue evaluando en cada petición.
- `procesamiento/polling.go`: `NuevoPolling` recibe la versión (obligatoria) y `Run` la sube al terminar cada ciclo, después del barrido.
- `procesamiento/asignacion.go`, `procesamiento/enlace.go`: las proyecciones reciben la versión y la suben tras confirmar cada evento.
- `cmd/tracking/main.go`: un solo contador por proceso, inyectado en proyecciones, polling y lecturas.
- `go.mod`: `golang.org/x/sync` pasa de indirecta a directa (misma versión).
- `README.md`: sección de la caché.
- Pruebas: una lectura para N peticiones en la misma versión (seguidas y simultáneas), relectura al subir la versión y al vencer el tope, la cancelación de una petición no llega a las demás, no se guardan errores, el Cliente no lee la caché, desalojo, una petición posterior al cambio no se une a una lectura anterior, el canal refleja el estado global con «afectado» en caché, el polling sube la versión después de registrar y barrer, y de punta a punta contra la base: un `viaje.estado_cambiado` y un `unidad.cambiada` invalidan la caché.

**Limitaciones:** el desalojo recorre el mapa en cada llenado (O(viajes) por llenado; se dejó un `shortcut`). Durante un ciclo de polling las posiciones nuevas se ven al terminar el ciclo, no al registrarse. Con varias réplicas, una que no recibió el evento sirve lo anterior hasta 15 s.

**Tras la revisión de `semantic_reviewer`:**
- Si el llenado vence por su propio plazo y a la petición le queda presupuesto, reintenta en vez de responder 500. Así queda el 499 → 503 «degradado» del bff, como sin caché.
- **Reintento, según la revisión del Lead (DEC-176 #1):** espera exponencial con jitter completo, de 50 ms a un techo de 3 s por espera y hasta 15 intentos. La versión y la llave se recalculan en cada intento. El `ctx` de la petición corta el ciclo, también a mitad de una espera, y entonces responde con su propio error (499), no con el plazo vencido. Pruebas: `TestBackoffConTechoYJitter`, `TestLlenadoVencidoSeRindeTras15Intentos`, `TestReintentoCortadoPorElCtx` y `TestReintentoRecalculaLaVersion`; cada una falla con su mutación.
- Un pánico en el llenado se devuelve como error. `DoChan` lo relanzaría fuera del `recover` de `net/http` y tumbaría todo `tracking`.
- Pruebas nuevas: `TestListarLecturaSolapadaConUnCambioNoSeConserva` (la entrada se marca con la versión leída antes de leer), `TestLlenadoVencidoReintentaSiQuedaPresupuesto` y `TestPanicoEnElLlenadoSaleComoError`. Cada una falla con su mutación.

**Archivos modificados:**
- `procesamiento/cache.go`, `procesamiento/cache_test.go`, `procesamiento/lectura.go`, `procesamiento/canal.go`, `procesamiento/polling.go`, `procesamiento/asignacion.go`, `procesamiento/enlace.go`, `cmd/tracking/main.go`, `go.mod`, `README.md`, `CHANGELOG.md`
- Pruebas ajustadas a los constructores: `cmd/tracking/main_test.go`, `procesamiento/{lectura,canal,polling}_test.go`, `procesamiento/{almacen,asignacion,enlace,lectura,posicion_actual,aislamiento_clientes}_integration_test.go`

## 2026:12:15 10:00

**Resumen:** pendientes menores de las revisiones de #52, #55 y #58. Sin cambio de comportamiento.

**Cambios:**
- `procesamiento/sinsenal.go`: el comentario y el Warn de `canalCaido` ya no dicen «último estado conocido» (`Canal.Estado` no devuelve error; la rama queda para otras fuentes del puerto).
- `cmd/tracking/main.go`: el armado de la lista de workers sale a `workersDeTracking` para poder probar que incluye la purga.
- `README.md`: se documenta que el `499` de cancelación del cliente no está en el contrato.
- Pruebas: `TestPurgaReady` (antes de Run, durante Run tras un fallo de purga, tras Run) y `TestWorkersDeTrackingIncluyeLaPurga` (busca la purga por nombre, sin fijar orden ni total, con y sin polling; falla si se quita de la lista).

**Ya estaba hecho:** README y CHANGELOG ya decían que una condición detectada se cierra con `recuperado` si la unidad reporta con el canal caído (DEC-170 #3), con su prueba `TestCanalCaidoCierraLaCondicionSiLaUnidadReporta`; el caso «`Canceled` con petición vencida por deadline» ya está en `TestEscribirErrorCancelacion`.

**Fuera de alcance:** lotes/timeout de la purga y reintento tras fallo.

**Archivos modificados:**
- `procesamiento/sinsenal.go`, `procesamiento/purga_test.go`, `cmd/tracking/main.go`, `cmd/tracking/main_test.go`, `README.md`, `CHANGELOG.md`

## 2026:12:14 17:20

**Resumen:** la serie cruda de posiciones ya se purga sola. `Almacen.PurgarPosiciones` (retención de 90 días, DEC-159 #9) solo la invocaban las pruebas, así que en producción la tabla `procesamiento.posicion` crecía sin límite.

**Cambios:**
- `procesamiento/purga.go` (nuevo): worker `Purga` con el mismo patrón que `Polling` y `Detector` (`Esperar` inyectable, `Run` cancelable que devuelve nil al apagar). Purga una vez al arrancar y luego cada 24 h (`IntervaloPurga`, sin variable de entorno). Un error se registra con Warn y el bucle sigue; el éxito registra cuántas filas borró. Con varias réplicas todas purgan: el DELETE por corte es idempotente, sin lock.
- `cmd/tracking/main.go`: `construirWorkers` suma la purga al grupo de workers.
- `procesamiento/purga_test.go` (nuevo): purga al arrancar y en cada tick, y un error de purga no detiene el bucle (sin sleeps reales).

**Limitaciones:** si el servicio se reinicia a diario, purga en cada arranque; es inocuo por idempotente.

**Archivos modificados:**
- `procesamiento/purga.go`, `procesamiento/purga_test.go`, `cmd/tracking/main.go`, `CHANGELOG.md`

## 2026:12:14 14:10

**Resumen:** la cancelación de la lectura por el cliente ya no se registra como ERROR. El bff cancela a propósito `GET /api/v1/viajes/{id}/canal` y cada vez dejaba una línea `context canceled`.

**Cambios:**
- `procesamiento/lectura.go`: `escribirError` recibe la petición. Si el error es `context.Canceled` y `r.Context().Err() == context.Canceled` (el cliente cerró), registra en Debug y responde 499 sin cuerpo. El resto sigue igual: errores reales y `context.DeadlineExceeded` (timeout propio del servicio) salen como ERROR con 500. Un `context canceled` con la petición viva (p. ej. un fallo de base de datos por apagado del servicio) también sigue como ERROR.
- `procesamiento/canal.go`, `procesamiento/sinenlazar.go`: los llamadores pasan `r` (aplica a las tres rutas que usan `escribirError`).
- `procesamiento/escribir_error_test.go` (nuevo): captura el log; cliente cancela no deja ERROR y da 499 sin cuerpo; error real, timeout propio, `canceled` con petición viva y cancelación con otro error sí dejan ERROR. Mutación: quitar la distinción hace fallar la prueba.

**Limitaciones:** si algún día el servidor fija un `BaseContext` que se cancela al apagar, un apagado sería indistinguible de un cliente que cierra; hoy no se fija.

**Archivos modificados:**
- `procesamiento/lectura.go`, `procesamiento/canal.go`, `procesamiento/sinenlazar.go`, `procesamiento/escribir_error_test.go`, `CHANGELOG.md`

## 2026:12:10 21:00

**Resumen:** E2-T15 PR 2 (tras la revisión de #52 y DEC-170 #18): ruta `GET /api/v1/viajes/{id}/canal` (`obtenerCanalViaje`, contrato `tracer.56`) con el estado del canal de entrada de GPS, y el detector no abre `SIN_SENAL` con el canal caído (DEC-170 #3, #12 a #18).

**Cambios:**
- `go.mod`: pin de `api-client-go` a `v0.1.0-tracer.56`. `go build` limpio tras el bump, sin renombres de constantes (§8).
- `procesamiento/canal.go` (nuevo): `Canal` (estado global en memoria, `desde` estable; `Estado` lee y escribe bajo el mismo candado) y `LecturaCanal` (ruta: solo audiencia Interna con los roles de las posiciones; 200, 204, 404, 403, 401, 500 si `Estado` falla).
- **El canal está caído solo si la última consulta a Motive falló** (error HTTP o paginación incompleta, DEC-170 #18a). Un fallo local al registrar una posición no cuenta: sigue sin avanzar el instante del sondeo (frena la detección, #49) y deja un Warn, pero la ruta no devuelve `caido` por eso. Se quitó la segunda señal («ninguna unidad en marcha reportó en N s») y con ella `CANAL_SILENCIO` (#18b): no hay variable N.
- `procesamiento/sinsenal.go`: `SondeoExitoso` recuerda si la última consulta falló (`FijarFallo`, `Fallido`). `Detector.Canal`: con el canal caído no abre condiciones y una condición ya detectada se congela (no suma unidades sin evento, #14c; sí se cierra con `recuperado` si la unidad reporta, #3).
- `procesamiento/polling.go`: la consulta fallida o con paginación incompleta marca el fallo; una consulta buena lo limpia aunque falle un registro; un apagado a medio ciclo no cuenta.
- `procesamiento/almacen.go`: `TieneGPSEnlazado`.
- **Viaje afectado** (usado por la ruta): viaje en curso (`EN_EMBARQUE`, `EN_TRANSITO`, `EN_DESTINO`, `EN_DESCARGA`) con al menos una unidad de su escolta cuyo `ViajeEnCurso` resuelve a ese viaje y que tiene un vehículo de Motive vigente. Una unidad atribuida a otro viaje en curso no lo hace afectado (204). Es más estricto que «al menos una unidad con GPS enlazado» de DEC-170 #15; coincide con las posiciones y el detector.
- Pruebas: ruta (200 normal, 200 caído con `desde`, 204, 404, 403 incluido rol de la lista con audiencia Cliente, 401, 500 si `Estado` falla), transición normal-caído-normal con `desde` estable, el detector no abre con el canal caído, no cierra ni amplía una condición abierta, no reabre tras `recuperado`, el fallo local de registro no marca el canal, y el cableado de `main`.
- Mutaciones que hacen fallar su prueba: quitar la supresión, congelar solo con `prev == nil` o `prev` no detectado, dejar crecer el conjunto de la condición abierta, la ruta ignorando el error de `Estado`, quitar la comprobación de audiencia, marcar fallo por un registro fallido, no limpiar el fallo con una consulta buena, reiniciar `desde` en cada evaluación.

- **Sin evidencia, 204** (DEC-170 #17c): `SondeoExitoso.Consultado` y `EstadoCanal.SinCiclo`. Antes del primer ciclo de polling, o sin `MOTIVE_API_KEY`, la ruta responde `204` y no `200 normal`.
- `procesamiento/sinsenal.go`: se quita el comentario obsoleto de `canalCaido` sobre el error de `Estado`.
- Pruebas nuevas: cierre con el canal caído (la unidad reporta y la condición pasa a `recuperado`) y ruta `204` sin ciclo. Mutaciones: congelar también la rama de cierre; responder `normal` con `SinCiclo`.

**Limitaciones:** estado en memoria y UNA instancia (README). `Canal.Estado` hoy no devuelve error; el puerto lo conserva para el 500 de la ruta. Se retoma la señal de silencio con webhooks (DEC-170 #18).

**Archivos modificados:**
- `go.mod`, `go.sum`, `cmd/tracking/main.go`, `cmd/tracking/main_test.go`, `procesamiento/canal.go`, `procesamiento/canal_test.go`, `procesamiento/canal_integration_test.go`, `procesamiento/sinsenal.go`, `procesamiento/polling.go`, `procesamiento/polling_test.go`, `procesamiento/lectura_test.go`, `procesamiento/almacen.go`, `README.md`, `CHANGELOG.md`

## 2026:12:10 12:00

**Resumen:** segunda revisión del PR #49: el aviso del sondeo estancado ya tiene prueba por `Evaluar`, su texto describe lo que pasa de verdad y el reinicio de la cuenta tiene una prueba que la cadencia de 5 min no tapa.

**Cambios:**
- `procesamiento/sinsenal.go`: el Warn dice que la edad de las muestras deja de crecer y no se abren alertas nuevas por tiempo (con un sondeo viejo el detector sí evalúa y puede cerrar condiciones; ya no se afirma lo contrario).
- `procesamiento/sinsenal_test.go`: `TestEvaluarAvisaSondeoEstancado` (falla si se quita `d.vigilarSondeo(ahora, ok)` de `Evaluar`) y `TestVigilarSondeoAvanceReiniciaLaCuenta` (reloj controlado; el segundo estancamiento ocurre a menos de 5 min del primer aviso; falla si se quita el reinicio por avance).

## 2026:12:09 16:00

**Resumen:** respuesta a la revisión del PR #49 (NEEDS_CHANGES): la paginación incompleta ya no cuenta como sondeo exitoso, el detector avisa cuando el sondeo no avanza o queda inerte, las tres mutaciones sobrevivientes ahora fallan y se documenta que polling y detector asumen UNA instancia de `tracking`.

**Cambios:**
- `ingest/cliente_motive.go`: una página vacía antes de cubrir `pagination.total` devuelve lo leído junto con `ErrPaginacionIncompleta`. Sin `pagination.total` (o en 0) se conserva el comportamiento anterior: la página vacía cierra con éxito.
- `procesamiento/polling.go`: ante `ErrPaginacionIncompleta` registra lo leído como antes, pero el ciclo cuenta como fallido (`Errores++`, Warn) y no marca el sondeo.
- `procesamiento/sinsenal.go`: Warn limitado del detector cuando el instante del sondeo no avanza (primer aviso tras 2 min sin avance, luego cada 5 min; un avance lo reinicia); cubre también «sin sondeo desde el arranque». No cambia ninguna decisión. Método `Detector.Sondeo()` para comprobar el cableado.
- `cmd/tracking/main.go`: el armado del detector y el polling pasa a `armarSinSenal`; sin `MOTIVE_API_KEY` se avisa con Warn que el detector no evaluará nunca. El aviso de canal caído sigue siendo E2-T15.
- Pruebas: `TestSinSenalSinSondeoNoCierraNiDescarta` (guarda `!ok`), `TestPollingMarcaElInicioDelCicloNoElFin` (el reloj avanza durante el ciclo), `TestArmarSinSenalComparteElSondeo` y `...SinKeyAvisa...` (cableado), `TestClienteMotive_PaginaVaciaAntesDelTotalEsIncompleta`, `TestPollingPaginacionIncompletaRegistraYNoMarca`, `TestVigilarSondeo*`.
- Corrección de la nota anterior: el instante subestima la edad en el ciclo COMPLETO (consulta + registro), no solo la consulta.
- Mutaciones comprobadas: quitar la guarda `!ok`, marcar con el fin del ciclo, quitar `polling.Sondeo = sondeo` y quitar el chequeo de paginación incompleta hacen fallar su prueba.

**Limitación conocida: una sola instancia.** El instante del sondeo y el estado del detector viven en memoria de cada proceso. Con dos réplicas de `tracking`, cada una evalúa contra su propio sondeo y se observa `detectado`, `recuperado`, `detectado` sobre la misma unidad. No se resuelve con tablas nuevas: se asume UNA instancia por ahora. Por confirmar con infra cuántas réplicas correrán en AWS.

**Archivos modificados:**
- `ingest/cliente_motive.go`, `ingest/cliente_motive_test.go`, `procesamiento/polling.go`, `procesamiento/polling_test.go`, `procesamiento/sinsenal.go`, `procesamiento/sinsenal_test.go`, `procesamiento/sinsenal_integration_test.go`, `cmd/tracking/main.go`, `cmd/tracking/main_test.go`, `README.md`, `CHANGELOG.md`

## 2026:12:09 12:00

**Resumen:** el detector de `SIN_SENAL` mide la edad de cada muestra contra el instante del último sondeo exitoso de Motive, no contra su reloj, y el plazo `alerta_sin_senal` por omisión pasa de 60 s a 90 s (DEC-170, medición de polling a 15 s). Se quita la fase del polling (hasta un ciclo) de la edad.

**Cambios:**
- `procesamiento/sinsenal.go`: tipo `SondeoExitoso` (instante en memoria, sin tabla) y puerto `FuenteSondeo`. `NuevoDetector` recibe la fuente; `Evaluar` toma de ella el «ahora» de toda la pasada. Sin sondeo exitoso desde el arranque no evalúa (ni abre, ni cierra, ni descarta): un reinicio no inventa alertas. `detectado_en` y sus pisos, la exclusión por muestra vieja (DT-41), la condición única por viaje, la atomicidad estado+outbox y la reconciliación no cambian.
- `procesamiento/polling.go`: el campo `Sondeo` se marca al terminar un ciclo sin error (consulta y registro completos) con el inicio del ciclo. Un ciclo fallido no avanza el instante: con Motive caído la edad no crece y no se abren condiciones nuevas (supresión de DEC-170 #3 por construcción). El aviso de canal caído no se implementa (E2-T15).
- `procesamiento/parametro.go`: `AlertaSinSenalInicial` 60 s → 90 s (rige mientras no llegue `parametro.cambiado`; sigue editable vía Catálogos, que siembra su valor en su propio PR). El umbral de recuperación no depende del plazo: no cambia.
- `cmd/tracking/main.go`: crea el `SondeoExitoso` y lo comparte entre detector y polling. Sin `MOTIVE_API_KEY` no hay sondeo y el detector no evalúa.
- `README.md`: regla, valores por omisión y la nueva medición de edad.
- Pruebas: `TestSinSenalMideLaEdadAlUltimoSondeo`, `TestSinSenalSinSondeoNoEvaluaYElCanalCaidoNoAbre`, `TestPollingMarcaElSondeoSoloSiElCicloEsExitoso`. Ajustadas a 90 s por omisión: `TestParametroCambiado`, `TestSinSenalUnaUnidad`, `TestSinSenalDosUnidadesUnaCondicion`, `TestSinSenalReconciliaAlArrancar`, `TestSinSenalEstadoYOutboxAtomicos`, `TestSinSenalReasignacionYTermino` (tiempos desplazados; la lógica probada es la misma). El helper `detectorDe` hace coincidir el último sondeo con el reloj de la prueba.
- Mutaciones comprobadas a mano: medir contra `d.reloj` hace fallar las dos pruebas del detector; marcar el sondeo en un ciclo con errores hace fallar la del polling.

**Pendiente:** un ciclo con error al registrar una posición (no solo al consultar) tampoco avanza el instante; si una posición envenenada falla siempre, congela la detección. Por confirmar con PM.

**Archivos modificados:**
- `procesamiento/sinsenal.go`, `procesamiento/polling.go`, `procesamiento/parametro.go`, `cmd/tracking/main.go`, `README.md`, `procesamiento/sinsenal_integration_test.go`, `procesamiento/polling_test.go`, `CHANGELOG.md`

## 2026:12:08 14:00

**Resumen:** con la llave sin payload, un duplicado de la misma muestra puede traer otro payload (webhook sin `vehicle_state`). El duplicado ya no reescribe `posicion_actual`: solo completa lo vacío. Corrige el hallazgo bloqueante de la revisión del PR #46.

**Cambios:**
- `procesamiento/almacen.go`: en el camino de duplicado de DT-38, `posicion_actual` se actualiza con `COALESCE` solo en `viaje_id`, `cliente_id`, `direccion` y `gps_id` vacíos (misma guarda de viaje que antes). No toca `estado_vehiculo`, `velocidad`, `rumbo`, `payload` ni `received_at`. `located_at` más reciente sigue reemplazando la fila; `reponerPosicionActual` conserva su regla (copia la serie, que es la primera copia). Un webhook sin estado ya no puede pasar una unidad de `estacionado` a `detenido` ni abrir `SIN_SENAL`.
- `procesamiento/enlace_integration_test.go`: `TestDuplicadoSinEstadoNoPisaPosicionActual` (otro payload y sin estado: conserva estado, velocidad, dirección y payload; completa unidad, viaje y cliente; la serie conserva la primera copia, una sola fila).
- `procesamiento/atribucion_integration_test.go`: las pruebas de DT-38 (`TestReatribuirMuestraRepetidaSinUnidad`, `...SinViaje`) verifican también estado y velocidad.
- `ingest/motive.go`: comentario del camino `vehicle_state` → `type`.
- Mutación comprobada a mano: volver a reescribir la fila completa en el duplicado hace fallar la prueba nueva (estado y dirección quedan nulos).
- Colisiones: no hay contador nuevo. `Duplicadas` del resumen del ciclo de polling ya cuenta toda muestra cuya llave existía, incluidas las fundidas por llave sin payload.

**Pendiente (no verificado, requiere decisión de PM):** vocabulario de `estado_vehiculo`. Sin `vehicle_state`, el webhook guarda `type` (`vehicle_moving`, ...) y `clasificar` solo reconoce `moving` y `off`: esa muestra se clasifica por velocidad. Mapear `type` o descartarlo cambia el contrato de entrada y no se hizo. Si el webhook llega primero, la serie conserva su estado sin vocabulario de `vehicle_state` y sin dirección (la serie no se actualiza). Tampoco se verificó la unidad de `speed` del webhook.

**Archivos modificados:**
- `procesamiento/almacen.go`, `procesamiento/enlace_integration_test.go`, `procesamiento/atribucion_integration_test.go`, `ingest/motive.go`, `CHANGELOG.md`

## 2026:12:08 13:00

**Resumen:** la `dedup_key` deja de incluir el payload (DEC-170, `docs/arquitectura-aws/decisiones-gps-aws.md` §2): la misma muestra por polling y por webhook comparte llave y ya no se guarda dos veces.

**Cambios:**
- `ingest/normalizador.go`: `llaveDedup` calcula SHA-256 de `fuente`, `vehicle_id` y `located_at` (instante UTC en RFC3339Nano, con la precisión completa del proveedor). Se elimina `jsonCanonico`; el payload se sigue validando como JSON. El esquema no cambia: sigue siendo la clave primaria de `procesamiento.posicion` y `RegistrarPosicion` sigue con `ON CONFLICT (dedup_key) DO NOTHING`.
- `ingest/normalizador_test.go`: `TestDedupKeyDeterminista` fija que payloads distintos dan la misma llave y que fuente, `vehicle_id`, `located_at` y una fracción de segundo distinta dan llave distinta.
- `procesamiento/enlace_integration_test.go`: `TestDuplicadoConOtroPayloadCompletaUnidad` (reentrega con otro payload cae en el duplicado de DT-38: completa `unidad_id` y `posicion_actual`, sin segunda fila).
- Mutación comprobada a mano: ambas pruebas fallan si se vuelve a incluir el payload en la llave.

**Aviso de despliegue:** la fórmula cambia. Una fila guardada con la fórmula vieja no deduplica contra una muestra nueva igual, y quedarían las dos. Es seguro hoy porque en demo y pruebas no hay datos productivos. Después del primer despliegue productivo habría que recalcular las llaves o convivir con dos fórmulas.

**Pendiente (no verificado):** que polling y webhook de Motive entreguen el mismo `located_at` (formato y fracciones) para la misma muestra. Si difieren, la duplicación reaparece.

**Archivos modificados:**
- `ingest/normalizador.go`, `ingest/normalizador_test.go`, `procesamiento/enlace_integration_test.go`, `CHANGELOG.md`

## 2026:12:08 12:01

**Resumen:** corrige que una unidad con la última muestra en marcha de hace días abra `SIN_SENAL` al entrar a un viaje (DT-41, pendiente de DEC-166; decisión del Lead, opción A con N = 1 hora).

**Cambios:**
- `procesamiento/sinsenal.go`: constante `AntiguedadMaximaAlEntrar` (1 hora, con `shortcut:` para subirla a parámetro). En `sinSenal`, la unidad cuya última muestra en marcha es más vieja que 1 hora **antes de su entrada al viaje** queda sin datos y no cuenta. La antigüedad se mide contra la entrada, no contra la hora actual: una pérdida real durante el viaje sigue alertando a los 60 s aunque el viaje dure horas. Borde estricto (exactamente 1 hora cuenta). Solo aplica a la muestra en marcha; `detenido` conserva su regla.
- Contrato `tracer.55`: sin contradicción. Es un filtro previo; `detectado_en` y sus pisos (vencimiento, `recuperado_en` + 1 µs, entrada) no cambian. Con dos unidades sigue habiendo una sola condición y solo cuentan las no excluidas.
- `procesamiento/sinsenal_test.go`: `TestMuestraVieja` (15 días no abre; borde de 1 hora; viaje de 10 h con unidad perdida al poco de entrar; pérdida a los 9 h 59 min abre a los 60 s; `detenido` no se excluye; reportar en marcha y callarse abre) y `TestMuestraViejaDosUnidades`.
- Mutación comprobada a mano: la prueba falla si la antigüedad se mide contra la hora actual en vez de la entrada.

**Archivos modificados:**
- `procesamiento/sinsenal.go`, `procesamiento/sinsenal_test.go`, `CHANGELOG.md`

## 2026:12:08 12:00

**Resumen:** prueba que fija DEC-166 #14 para la alerta de pérdida de señal con dos unidades. Solo pruebas, sin cambio de comportamiento.

**Cambios:**
- `procesamiento/sinsenal_test.go`: `TestDetectadoMenorEntreUnidades`. La unidad A vence a los 100 s y entró al viaje a los 500 s; la B vence a los 200 s y entró a los 10 s; ambas sin señal a los 600 s publican `detectado_en` a los 200 s, no a los 500 s. Variantes con el piso de `recuperado_en` + 1 µs (250 s sube a 250 s + 1 µs; 150 s no altera los 200 s).
- Mutación comprobada a mano: la prueba falla si `sinSenal` toma el mayor en vez del menor entre unidades, y si se quita el `max` con la entrada al viaje.

## 2026:12:07 16:30

**Resumen:** E2-T14 (DEC-166, contrato `tracer.55`): alerta de pérdida de señal. `tracking` detecta por viaje, publica `sin_senal.detectado` y `sin_senal.recuperado` por un outbox propio y consume `parametro.cambiado`.

**Cambios:**
- `go.mod`: `api-client-go` de `v0.1.0-tracer.54` a `v0.1.0-tracer.55`. `go build ./...` inmediato (git-workflow §8): sin renombres de constantes de enum, como avisa el CHANGELOG del contrato.
- `migrations/procesamiento/0009_sin_senal.sql`: tablas `parametro` (valor y `cambiado_en`), `sin_senal_viaje` (último evento por viaje, último `recuperado_en` y unidades sin señal) y `outbox`, con grants mínimos (sin `DELETE` salvo en `sin_senal_viaje`).
- `cmd/migrate/main.go`: `ALTER ROLE op_procesamiento SET search_path TO procesamiento`, porque el relay de `platform-go/outbox` consulta `outbox` sin calificar. **Hay que correr el bootstrap antes de arrancar el relay.**
- `procesamiento/parametro.go`: `ProyeccionParametro` consume `parametro.cambiado` (`frescura_posicion`, `alerta_sin_senal`): valor y `cambiado_en` en la misma tx que el inbox, descarta un `cambiado_en` anterior al guardado, ignora nombres desconocidos y valores <= 0. Defaults 300 s y 60 s.
- `procesamiento/sinsenal.go`: clasificación de DEC-165 #2, detección por viaje, `detectado_en` con sus tres pisos, `recuperado_en` con su causa, y `Detector` (worker, una pasada al arrancar que reconcilia y luego una por `SIN_SENAL_INTERVALO`, 5 s por defecto). Cada viaje se evalúa en una tx que bloquea su fila de `unidad_viaje`; el estado y el outbox se escriben juntos. `evento_id` determinista.
- `procesamiento/enlace.go`: `Suscribir` agrega `parametro.cambiado` al durable único; `enTx` pasa a la función compartida `conInbox`.
- `cmd/tracking/main.go`: arma `ProyeccionParametro`, `Detector` y el relay de outbox; `SIN_SENAL_INTERVALO`; avisa en el log si `MOTIVE_POLL_INTERVAL` supera la meta de 15 s.
- `procesamiento/polling.go`: `IntervaloPollingMeta` = 15 s y comentario de que 30 s es solo de prueba y que el webhook llega con AWS.
- Pruebas: unitarias de clasificación, borde estricto, dos unidades y pisos; de integración con Postgres: parámetros (reentrega, desorden, reinicio), una y dos unidades, estacionado y detenido, parámetro persistido, reinicio y reconciliación, atomicidad estado/outbox, reasignación y término del viaje; grants y `search_path` en `cmd/migrate`.
- `README.md`: sección de la alerta, variable nueva y cadencia de producción.

**Límite:** sin Motive no hay muestras nuevas, así que si Motive deja de responder todas las unidades en marcha alertan a la vez. No hay histéresis (DEC-166 #9). No se probó el durable contra un NATS real (`nats-server` no estaba instalado): `TestSuscribirPorElBus` sigue saltándose sin `NATS_SERVER_BIN`.

**Archivos modificados:**
- `go.mod`, `go.sum`, `README.md`, `CHANGELOG.md`
- `cmd/migrate/main.go`, `cmd/migrate/main_test.go`, `cmd/tracking/main.go`
- `migrations/migrations.go`, `migrations/procesamiento/0009_sin_senal.sql`
- `procesamiento/parametro.go`, `procesamiento/sinsenal.go`, `procesamiento/enlace.go`, `procesamiento/polling.go`
- `procesamiento/sinsenal_test.go`, `procesamiento/sinsenal_integration_test.go`, `procesamiento/enlace_test.go`, `procesamiento/enlace_integration_test.go`, `procesamiento/bus_integration_test.go`

## 2026:12:07 13:36

**Resumen:** Revisión del PR #34 (E2-T13): cota de privacidad entre clientes en la lectura (DEC-165 #4 más una cota de privacidad entre clientes), `reponerPosicionActual` deja de estampar viaje y cliente, y la migración `0008` ya no reescribe la serie.

**Cambios:**
- `procesamiento/almacen.go`, `procesamiento/lectura.go`, `procesamiento/asignacion.go` (ALTO, privacidad): `listarPosicionesViaje` omite, **solo para la audiencia Cliente**, una posición cuyo `located_at` cae dentro de la ventana de un viaje de OTRO cliente de esa unidad o de la que tenía el vehículo al tomar la muestra (`Almacen.PosicionDeOtroCliente`, sobre `unidad_viaje`). Ventana: desde `asignada_en` de la unidad (inclusivo) hasta `estado_en` si el viaje terminó (exclusivo), o abierta si sigue en curso; un viaje que no ha salido no cuenta. Interna no se filtra. Si el servicio anterior fue del mismo cliente, la posición se muestra. Reproducido antes del arreglo por la ruta HTTP de Cliente (unidad que sirvió a un cliente y hoy sirve a otro).
- `procesamiento/almacen.go` (MEDIO): `reponerPosicionActual` deja `viaje_id` y `cliente_id` en `NULL` (se quita el CTE `vj`). Nada los leía para autorizar. La vía de DT-38 no cambia: la ingesta de una muestra nueva atribuida a la unidad sigue estampando el viaje y el cliente que le calcula el atribuidor; la diferencia es solo que la reposición (muestra que puede tener días, o de otra unidad) ya no lo hace, y por eso un viaje que aparece después ya no completa esos campos.
- `migrations/procesamiento/0008_direccion.sql` (MEDIO): se quita el `UPDATE` de `direccion` sobre toda la serie `posicion` (bloqueaba ingesta y lectura dentro de la transacción única de `platform-go` v0.1.13). Se conserva la columna en ambas tablas, el relleno de `posicion_actual` desde su payload y el índice `posicion_vehiculo_located_idx` (153 ms a 6 ms). **La dirección de las muestras viejas de `posicion` no se completa; las nuevas sí.** El recorte del relleno ahora iguala a `strings.TrimSpace` de `ingest` (espacio Unicode, no solo `' '`).
- `procesamiento/enlace.go` (BAJO): `aplicarEnlace` recorre las unidades con `ORDER BY unidad_id` para que dos eventos del mismo vehículo bloqueen las filas de `posicion_actual` en el mismo orden.
- Pruebas: `procesamiento/aislamiento_clientes_integration_test.go` (el caso del revisor, bordes de la ventana, mismo cliente, sin servicio previo, traspaso de unidad, cliente vs Interna), vehículo en disputa entre dos unidades, `reponer` concurrente contra el polling y otros eventos (`-race`), aserción restaurada de que el barrido no reescribe `posicion_actual` (por `xmin`), `TestDireccionNoSeFiltraAErrores` ahora falla si un error cita el valor recibido (comprobado envolviendo el error de `time.Parse`) y la migración se prueba con recortes Unicode. Se ajustaron tres pruebas que fijaban el estampado de viaje y cliente.
- `README.md`: cota entre clientes, límite conocido al soltar un vehículo, costo corregido (unas tres consultas por muestra) y migración sin reescritura de la serie.

**Límite:** al soltar un vehículo no se repone a la unidad que lo recupera; su posición aparece en el siguiente ciclo del polling. La cota entre clientes solo conoce la escolta vigente de cada viaje. Sin tope de longitud de la dirección (decisión del Lead).

**Archivos modificados:**
- `README.md`, `CHANGELOG.md`
- `ingest/direccion_test.go`
- `migrations/procesamiento/0008_direccion.sql`
- `procesamiento/almacen.go`, `procesamiento/asignacion.go`, `procesamiento/enlace.go`, `procesamiento/lectura.go`
- `procesamiento/aislamiento_clientes_integration_test.go`, `procesamiento/atribucion_integration_test.go`, `procesamiento/enlace_integration_test.go`, `procesamiento/lectura_test.go`, `procesamiento/posicion_actual_integration_test.go`

## 2026:12:07 13:30

**Resumen:** E2-T13 PR 2 (DEC-165, contrato `tracer.54`): la posición actual de una unidad sale de la última muestra de su vehículo enlazado (aunque sea anterior al enlace) y la lectura del panel devuelve la dirección legible de Motive. La serie `posicion` sigue estricta.

**Cambios:**
- `go.mod`: `api-client-go` de `v0.1.0-tracer.53` a `v0.1.0-tracer.54`. `go build ./...` inmediato (git-workflow §8): sin renombres de constantes de enum.
- `ingest/motive.go`, `ingest/normalizador.go`: extrae `current_location.current_location` a `PosicionNormalizada.Direccion` (`*string`, recortada). Un valor que no sea cadena o venga vacío da `nil` sin descartar la posición del vehículo. No cambia la `dedup_key`.
- `migrations/procesamiento/0008_direccion.sql` (nueva, aditiva e idempotente): `direccion TEXT NULL` en `posicion` y `posicion_actual`, completa las filas previas de `posicion_actual` desde su payload (la serie no, ver la entrada más reciente) e índice `posicion_vehiculo_located_idx`. Sin grants nuevos (no hay tabla ni función nuevas; los de `0002` cubren la columna) y la serie no recibe UPDATE de `direccion`.
- `procesamiento/almacen.go`, `procesamiento/enlace.go`: `reponerPosicionActual` deja en `posicion_actual` la última muestra del vehículo vigente de la unidad (sin viaje ni cliente). Se llama al llegar `enlace_motive.cambiado`, `unidad.cambiada` y en cada muestra registrada por el polling. Idempotente; no retrocede el `located_at` del mismo vehículo. La serie no se reescribe.
- `procesamiento/almacen.go`: regla 2b. `PosicionVigente` solo devuelve la fila si es del vehículo que la unidad tiene vigente ahora; una muestra atribuida a una unidad que hoy tiene otro vehículo no se proyecta a ella; reponer reemplaza la fila de otro vehículo aunque su `located_at` sea mayor. Enlace cerrado o unidad inactiva = sin posición actual. `ProyeccionEnlace.ConReloj` para pruebas.
- `procesamiento/lectura.go`: `PosicionUnidad.direccion` con audiencia Interna (valor o `null`); con Cliente siempre `null`. `movimiento` no se calcula aquí (lo calcula `bff`); `estado_vehiculo` y `velocidad` siguen en la lectura.
- La dirección es sensible: no se escribe en logs, errores ni métricas (revisados los `slog` y `fmt.Errorf` que reciben una muestra).
- Pruebas: `procesamiento/posicion_actual_integration_test.go` (muestra anterior al enlace, orden de eventos, vehículo sin muestras, cambio de vehículo, enlace cerrado, viaje que aparece después, dirección Interna y Cliente, migración reaplicada y logs sin dirección) e `ingest/direccion_test.go`. Se ajustaron cuatro pruebas que fijaban la regla anterior (la posición actual solo con muestras atribuidas; `posicion_actual` no se tocaba al reatribuir).
- `README.md`: regla de posición actual, serie estricta, regla 2b, dirección, costo y la nota de DEC-166 #9: con el motor apagado la API de posición actual de Motive deja de actualizarse y se queda en el evento de apagado.

**Límite:** cada muestra suma una consulta (`unidad_en`) y, si hay que reponer, la lectura de la última muestra del vehículo. Un viaje en curso que aparece después se toma en el siguiente ciclo del polling, no al llegar `viaje.*`. El webhook v2 no extrae dirección (su forma sigue sin verificar, DEC-159 #4).

**Archivos modificados:**
- `go.mod`, `go.sum`, `README.md`, `CHANGELOG.md`
- `ingest/motive.go`, `ingest/normalizador.go`, `ingest/direccion_test.go`
- `migrations/migrations.go`, `migrations/procesamiento/0008_direccion.sql`
- `procesamiento/almacen.go`, `procesamiento/enlace.go`, `procesamiento/lectura.go`
- `procesamiento/posicion_actual_integration_test.go`, `procesamiento/almacen_integration_test.go`, `procesamiento/atribucion_integration_test.go`, `procesamiento/enlace_integration_test.go`

## 2026:12:04 17:30

**Resumen:** Re-revisión del PR #31 (E2-T12): el estado de viaje fuera del contrato vuelve a ser reintentable, la carrera ingesta/evento se cierra con un barrido por ciclo de polling, y la CI corre por fin la prueba de `Suscribir` por un NATS real.

**Cambios:**
- `procesamiento/asignacion.go`, `procesamiento/enlace.go`: un estado de viaje que el contrato no lista ya no es `ErrPayloadInvalido`, sino `ErrEstadoFueraDeContrato`, que `despachar` devuelve: el bus lo reintenta y, agotados los intentos, lo cuarentena y se puede reproducir al actualizar el servicio (comportamiento previo al PR). Solo el payload malformado y el tipo no soportado se acusan con log.
- `procesamiento/almacen.go`, `procesamiento/polling.go`, `cmd/tracking/main.go`: `Almacen.Barrer` completa `unidad_id` de las muestras sin unidad recibidas en los últimos `VentanaBarrido` (15 min) con `unidad_en`, sin reescribir lo atribuido; el polling lo llama al final de cada ciclo (`Polling.Barrido`) y un fallo solo se loguea. `posicion_actual` se corrige por la vía de DT-38 cuando el polling repite o renueva la muestra. No requiere migración: usa el grant por columna de `0004`.
- `.github/workflows/ci.yml`: el job `build-test` levanta Postgres 17, descarga `nats-server` v2.15.3 con SHA-256 fijado, define `NATS_SERVER_BIN` y falla si hay pruebas saltadas o si `TestSuscribirPorElBus` no pasa. Consecuencia: la CI corre por primera vez todas las pruebas de integración con Postgres (antes se saltaban sin aviso).
- Pruebas: `TestIngestaConcurrenteConEvento` ahora siembra solo el enlace y deja llegar la unidad durante la ingesta, y exige que toda muestra acabe en `uA` (sin aceptar NULL ni otra unidad). `TestBarridoCierraLaCarreraIngestaEvento` reproduce la carrera sin azar y verifica DT-38 después. `TestBarridoRespetaAtribuidasYVentana`: no toca muestras con unidad ni fuera de la ventana, e idempotente. `TestDespacharAcusaSoloLoPermanente` y `TestErrorTransitorioSeReintenta` (`ErrViajeDesconocido` y base caída se reintentan, no se acusan). `TestPollingBarridoAlFinalDeCadaCiclo`.
- `README.md`: descarte acotado, barrido y su costo, CI con NATS; la republicación masiva del paso 4 de la nota de despliegue deja de ser un riesgo de pérdida.

**Límite:** el barrido recorre las muestras sin unidad de la ventana con un barrido secuencial; el índice parcial `posicion_sin_unidad_idx` no sirve al filtro por `received_at`. Medido con 500 000 filas sin unidad: 14 ms. Con series de millones de muestras sin unidad conviene un índice parcial por `received_at` (migración nueva).

**Archivos modificados:**
- `procesamiento/almacen.go`, `procesamiento/asignacion.go`, `procesamiento/polling.go`, `cmd/tracking/main.go`
- `procesamiento/asignacion_test.go`, `procesamiento/enlace_test.go`, `procesamiento/enlace_integration_test.go`, `procesamiento/polling_test.go`
- `.github/workflows/ci.yml`, `README.md`, `CHANGELOG.md`

## 2026:12:04 17:05

**Resumen:** Revisión del PR #31 (E2-T12): la atribución queda solo por enlace y unidad vigentes (se retira `dispositivo_gps`), `Suscribir` se prueba por un NATS real, los eventos inválidos ya no bloquean `viaje.*`, `reatribuir` se acota a las vigencias, y se documenta la nota de despliegue.

**Cambios:**
- `migrations/procesamiento/0007_retirar_dispositivo_gps.sql` (nueva, idempotente): `DROP TABLE IF EXISTS procesamiento.dispositivo_gps`. Sus grants de `0002` se van con la tabla; `0001` y `0002` no se tocan (la migración corre todo el conjunto en una transacción, por lo que reaplicar sigue funcionando). `posicion.gps_id` y `posicion_actual.gps_id` se conservan, siempre nulos.
- `procesamiento/almacen.go`, `procesamiento/atribucion.go`, `procesamiento/enlace.go`: se borran `DispositivoGPS`, `GuardarDispositivo`, `Dispositivo`, `atribuirPorDispositivo` y `Resolucion.Enlazado`. `Resolver` devuelve la unidad (o nil). Razón: sin la fila del enlace en la copia, el vehículo se trataba como "nunca enlazado" y caía a una unidad de `dispositivo_gps` que `reatribuir` no corrige (hallazgo 4); en producción nada llena esa tabla. Ahora esa muestra queda sin unidad y se completa al llegar el evento.
- `procesamiento/enlace.go`: `Suscribir` despacha con `despachar`. Un payload inválido o un tipo sin proyección se acusa con un `slog.Error` (tipo, `evento_id` y motivo, sin payload) en vez de devolver error: `platform-go/bus` no tiene error permanente (todo error se reintenta hasta `MaxIntentos` y va a cuarentena) y con `MaxAckPending: 1` cada reintento detiene `viaje.*` (hallazgo 7). Cambio de comportamiento: los `viaje.*` inválidos ya no llegan a cuarentena; el log es el único rastro.
- `procesamiento/enlace.go`: `reatribuir` solo recorre las muestras sin unidad dentro de alguna vigencia de enlace del vehículo (antes, todo lo posterior a `desde` de los vehículos enlazados). Medido con 300 000 muestras sin unidad de un vehículo: 9,4 s el primer relleno; republicar sobre historia ya atribuida bajó de 2,7 s a 62 ms. Sin tope por lote: lo que sobrara no tendría un evento posterior que lo completara (hallazgo 8).
- Pruebas: `procesamiento/bus_integration_test.go` publica por un NATS JetStream real los tres grupos de tipos (`enlace_motive.cambiado`, `unidad.cambiada`, `viaje.*`) y verifica que `Suscribir` los proyecta; un inválido de cada proyección va antes de lo válido y no acaba en cuarentena (se salta sin `NATS_SERVER_BIN`). Igualdad exacta de `cambiado_en` entre vigencia abierta y cerrada, en ambos órdenes. Audiencia Cliente con un rol permitido en `sin-enlazar` (403). Ingesta concurrente con la llegada de una unidad (no se pierde, no se duplica, no se reescribe). Se reescriben las pruebas que sembraban `dispositivo_gps`; `cmd/migrate` aplica `0001` y `0002` antes de comprobar `0002` sola.
- `README.md`, `docs/cargar-correspondencia-local.md`: la demo ahora siembra `enlace_motive` y `unidad_estado` (ya no `dispositivo_gps`); nota de despliegue; límite conocido del viaje; costo de `reatribuir`; cómo correr la prueba por el bus.

**Nota de despliegue (hallazgos 2 y 3).** El durable `procesamiento` ya existe con filtro solo de `viaje.*`. Ampliar sus filtros lo actualiza en su lugar pero no reentrega lo publicado antes, y una réplica con el código viejo manda los tipos nuevos a cuarentena. Orden: (1) migraciones, (2) `tracking` con los filtros nuevos, **una sola réplica** durante el despliegue (o recreación, no rolling), (3) `catalogos` y `operacion` publicando, (4) reiniciar `catalogos` y `operacion` para que republiquen el estado vigente. No se cambia el diseño del durable único.

**Límite conocido (hallazgo 5, anterior al PR):** el viaje y el cliente se resuelven al recibir la muestra, no en su `located_at`; una muestra tardía puede recibir el viaje en curso actual de su unidad.

**Pendientes:** la carrera entre ingesta y evento (hallazgo 12) sigue: una muestra resuelta antes de que el evento confirme y guardada después queda sin unidad hasta el siguiente evento del vehículo. `vehiculo_visto` y VIN/`number` sin purga (hallazgos 10 y 11) sin cambio.

**Archivos modificados:**
- `migrations/procesamiento/0007_retirar_dispositivo_gps.sql` (nuevo), `migrations/migrations.go`
- `procesamiento/almacen.go`, `procesamiento/atribucion.go`, `procesamiento/enlace.go`
- `procesamiento/bus_integration_test.go` (nuevo), `procesamiento/enlace_integration_test.go`, `procesamiento/enlace_test.go`, `procesamiento/atribucion_test.go`, `procesamiento/atribucion_integration_test.go`, `procesamiento/almacen_integration_test.go`, `procesamiento/lectura_integration_test.go`, `cmd/migrate/main_test.go`
- `README.md`, `docs/cargar-correspondencia-local.md`, `CHANGELOG.md`

## 2026:12:04 16:50

**Resumen:** E2-T12, PR 4: `tracking` atribuye cada muestra de Motive por el enlace de Motive y la unidad del roster vigentes en su `located_at` (contrato `tracer.53`, DEC-163, DEC-159 #16.13), y expone la lista de vehículos de Motive sin enlazar.

**Cambios:**
- `go.mod`, `go.sum`: pin de `api-client-go` a `v0.1.0-tracer.53`. `go build ./...` inmediato (git-workflow §8): sin renombres de constantes de enum.
- `migrations/procesamiento/0005_enlace_unidad.sql` (aditiva, idempotente): `enlace_motive` (por `enlace_id`), `unidad_estado` (secuencia, PK `unidad_id` + `cambiada_en`), `vehiculo_visto`, la función `procesamiento.unidad_en(fuente, vehicle_id, t)` y un índice parcial de muestras sin unidad. `0006_grants_enlace_unidad.sql`: grants propios y acotados (sin DELETE; `unidad_estado` solo SELECT e INSERT; la función no es ejecutable por PUBLIC). Cada REVOKE se acota a lo suyo.
- `procesamiento/enlace.go`: `ProyeccionEnlace` consume `enlace_motive.cambiado` y `unidad.cambiada` (decodifica con protojson, acepta snake_case y camelCase, ignora campos nuevos), idempotente por inbox y por (`enlace_id`, `cambiado_en`) / (`unidad_id`, `cambiada_en`), sin depender del orden de llegada. `Suscribir` crea el ÚNICO durable `procesamiento` para `viaje.*` y los dos tipos nuevos (el durable es por nombre de módulo: dos suscripciones se pisarían los filtros). `ProyeccionAsignacion.Suscribir` se movió ahí.
- `procesamiento/atribucion.go`: `Registrar` resuelve la unidad por enlace y roster en `located_at`. `NuevoAtribuidor` recibe además la `ProyeccionEnlace`.
- `procesamiento/almacen.go`: `RegistrarPosicion` lleva `vehiculo_visto` (`number`, `vin`, primera y última `received_at`) en la misma transacción; `VehiculosSinEnlazar`.
- `procesamiento/sinenlazar.go`, `cmd/tracking/main.go`: `GET /api/v1/vehiculos-motive/sin-enlazar`, solo audiencia Interna y roles `administrador`, `coordinador` y `jefe_operativo`; se monta con las mismas reglas de JWKS que la lectura de posiciones. `escribirError` pasa a función de paquete y deja pasar `Validacion` (400).
- Pruebas: unitarias (decodificación, guardas, atribuidor) e integración con Postgres (atribución en t, cambio de enlace, unidad que cambia de vehículo, desempate, eventos desordenados y repetidos, muestra anterior al primer estado, reatribución en ambos órdenes, ruta con cursor y roles, purga, migración reaplicable con grants).
- `README.md`, `docs/cargar-correspondencia-local.md`: el enlace sustituye a `dispositivo_gps` como fuente de la atribución.

**Cómo convive `dispositivo_gps` (decisión, con su razón):** la resolución nueva manda. `dispositivo_gps` se usa SOLO para un vehículo de Motive que nunca ha tenido un enlace (ninguna fila en `enlace_motive`), de modo que la atribución de la demo no se rompe mientras se enlazan los vehículos. En cuanto el vehículo tiene cualquier enlace, vigente o cerrado, el enlace es la única fuente. Razón: DEC-163 #8 y #10 y el contrato (muestra anterior al primer enlace queda sin unidad; enlace quitado o vehículo dado de baja, posiciones nuevas sin atribuir); con un respaldo "si no hay enlace en t" una fila vieja de `dispositivo_gps` reatribuiría justo lo que el contrato manda dejar sin unidad. **Plan de retiro:** cuando `catalogos` y `operacion` publiquen y todos los vehículos de Motive de la demo estén enlazados, retirar en un PR aparte la rama de respaldo (`atribuirPorDispositivo`), `GuardarDispositivo` y la tabla. Preferencia: retirarlo ya no es seguro, porque hoy `catalogos` y `operacion` todavía no publican los eventos (PR 2 y 3 de E2-T12) y la demo quedaría sin atribución.

**Retención:** `enlace_motive`, `unidad_estado` y `vehiculo_visto` son estado, no serie; no entran a la purga de 90 días.

**Pendientes:** `vehiculo_visto` no se rellena con lo ya guardado en `posicion`: un vehículo aparece en la siguiente lectura del polling y su `primera_muestra_en` es la primera tras el despliegue. La serie conserva `vehicle_id` de Motive y `unidad_id`, pero no el `vehiculo_id` del catálogo de entonces. `posicion_actual` no se completa al reatribuir en bloque, sino cuando el polling repite o renueva la muestra (DT-38).

**Archivos modificados:**
- `go.mod`, `go.sum`
- `migrations/procesamiento/0005_enlace_unidad.sql` (nuevo), `migrations/procesamiento/0006_grants_enlace_unidad.sql` (nuevo), `migrations/migrations.go`
- `procesamiento/enlace.go` (nuevo), `procesamiento/sinenlazar.go` (nuevo), `procesamiento/atribucion.go`, `procesamiento/almacen.go`, `procesamiento/asignacion.go`, `procesamiento/lectura.go`
- `cmd/tracking/main.go`
- `procesamiento/enlace_test.go` (nuevo), `procesamiento/enlace_integration_test.go` (nuevo), `procesamiento/atribucion_test.go`, `procesamiento/atribucion_integration_test.go`, `procesamiento/lectura_integration_test.go`
- `README.md`, `docs/cargar-correspondencia-local.md`, `CHANGELOG.md`

## 2026:12:04 13:55

**Resumen:** Revisión del PR #28 (DT-38): una muestra repetida de otra unidad ya no se proyecta como posición vigente de la unidad nueva, y el upsert de `posicion_actual` no pisa un viaje distinto.

**Cambios:**
- `procesamiento/almacen.go`: en un duplicado, `RegistrarPosicion` obtiene la unidad que la serie tiene para esa `dedup_key` (completa si era NULL, lee si no). Si es distinta de la atribución nueva, no toca `posicion_actual` y deja un `slog.Warn` con fuente, `vehicle_id`, unidad guardada y unidad nueva (sin payload ni coordenadas). El WHERE del upsert exige además `viaje_id` vacío o igual, así que con la misma `dedup_key` no cambia ni borra un viaje ya presente.
- `migrations/migrations.go`, `migrations/procesamiento/0002_grants.sql`: comentarios al día; solo `unidad_id` y `gps_id` se completan cuando eran NULL (0004, DT-38).
- Pruebas de integración: cambio de unidad (rojo antes del arreglo), viaje distinto no se pisa (rojo antes), privilegio por columna tras reaplicar dos veces las migraciones.

**Archivos modificados:**
- `procesamiento/almacen.go`
- `procesamiento/atribucion_integration_test.go`
- `migrations/migrations.go`
- `migrations/procesamiento/0002_grants.sql`
- `CHANGELOG.md`

## 2026:12:04 13:46

**Resumen:** Una muestra repetida ya no se descarta sin mirar su atribución (DT-38): si la unidad o el viaje existen ahora y antes no, se completan. Afecta a vehículos detenidos, cuya última muestra el polling reenvía en cada ciclo.

**Cambios:**
- `procesamiento/almacen.go`: `RegistrarPosicion` ante un duplicado (a) completa `unidad_id` y `gps_id` de la fila de `posicion` solo si `unidad_id` era nulo, y nunca `viaje_id` ni `cliente_id` de la serie (qué entra en la traza del viaje sigue pendiente de producto); (b) hace el upsert de `posicion_actual` también para duplicados, que ahora además escribe cuando la fila vigente es esta misma muestra y le faltaba `viaje_id` o `cliente_id`. Nunca retrocede `located_at`. Todo en la misma transacción; repetir no cambia nada más. El retorno `insertada` y los contadores del ciclo no cambian de significado: una muestra reatribuida sigue contando como duplicada.
- `migrations/procesamiento/0004_reatribuir_posicion.sql`: `GRANT UPDATE (unidad_id, gps_id)` sobre `posicion` a `op_procesamiento`. Antes la serie era de solo inserción; el resto de columnas sigue sin reescribirse. Va después de 0002, que revoca todo en cada corrida.
- Pruebas de integración: sin dispositivo y luego dispositivo, sin viaje y luego viaje en curso, muestra vieja que no retrocede, idempotencia y el privilegio por columna.
- `README.md`, comentarios de `atribucion.go`: reflejan la migración 0004 y la semántica de duplicada.

**Archivos modificados:**
- `procesamiento/almacen.go`
- `procesamiento/atribucion.go`
- `procesamiento/atribucion_integration_test.go`
- `migrations/procesamiento/0004_reatribuir_posicion.sql`
- `README.md`
- `CHANGELOG.md`

## 2026:12:04 12:05

**Resumen:** Sube `pf-pkg-platform-go` de v0.1.9 a v0.1.13 (DT-37): `migrate.Aplicar` aplica cada módulo en una transacción bajo `pg_advisory_xact_lock` con `lock_timeout` de 10 s. `cmd/migrate` deja de tomar su propio lock.

**Cambios:**
- `go.mod`/`go.sum`: solo cambia el pin de `pf-pkg-platform-go`; ningún otro módulo AI27 se mueve. `go build ./...` sin cambios de código por el bump. De v0.1.10 a v0.1.13 lo demás en platform-go es `arch-test` (reglas de `procesamiento` y arista `bff` → `procesamiento`), que no cambia el resultado aquí.
- `cmd/migrate/main.go`: se quita `pg_advisory_lock(748230)` de sesión y la constante `claveLockMigrate`; sobra con el lock transaccional de la plataforma. `TestRunConcurrente` (cuatro corridas simultáneas) se conserva sin cambios y pasa sin el lock propio; con v0.1.9 y sin lock falla, así que prueba que la plataforma lo cubre. Reemplaza la nota de concurrencia de la entrada del 2026:12:04 10:35, que queda como histórico.
- `migrations/procesamiento/0002_grants.sql`: sin cambios. El `REVOKE` acotado a las tres tablas que otorga 0002 se queda: con la transacción única ya no hay ventana intermedia, pero cada archivo sigue revocando solo lo suyo y `TestRunIdempotente` aplica 0002 sola.

**Archivos modificados:**
- `go.mod`
- `go.sum`
- `cmd/migrate/main.go`
- `CHANGELOG.md`

## 2026:12:04 10:35

**Resumen:** Nuevo `cmd/migrate`, el bootstrap de base de datos del desplegable tracking: aplica las migraciones de `procesamiento` con credencial administrativa antes de arrancar `cmd/tracking` (DT-33, DEC-096).

**Cambios:**
- `cmd/migrate/main.go`: lee `DB_ADMIN_URL`, abre una conexión administrativa y aplica `migrations.Modulo()` con `platform-go/migrate`; el resolver devuelve esa conexión para el rol `op_procesamiento`. Logs JSON de inicio y fin; código de salida `1` si falta la variable, no conecta o falla una migración. Mismo patrón que `cmd/migrate` de `pf-svc-mensajeria`, sin el `ALTER ROLE ... SET search_path`: procesamiento no usa outbox y fija el `search_path` por transacción.
- `cmd/migrate/main_test.go`: sin `DB_ADMIN_URL` falla; con Postgres, correr el bootstrap dos veces deja las mismas tablas y el rol (se salta sin `PROCESAMIENTO_TEST_DB`).
- `internal/dbtest`: `Serializar` (lock de sesión, como en mensajeria) para que las pruebas de integración de `cmd/migrate` y `procesamiento`, que corren en paralelo sobre la misma base, no se pisen el esquema ni el rol. `preparar` de `procesamiento` lo toma.
- CI: `go build ./cmd/migrate` junto al de `cmd/tracking`.
- Concurrencia: `cmd/migrate` toma `pg_advisory_lock(748230)` en la conexión admin antes de aplicar y lo suelta al terminar (clave propia, distinta de las de pruebas 727224, 727225, 748227 y 748228). Antes, dos corridas simultáneas fallaban con `tuple concurrently updated`. `platform-go/migrate` no trae lock ni registro de versiones.
- `migrations/procesamiento/0002_grants.sql`: el `REVOKE ALL ON ALL TABLES` pasa a las tres tablas que 0002 otorga. `platform-go/migrate` reejecuta todos los archivos en cada corrida, así que el REVOKE amplio quitaba los grants de `unidad_viaje` e `inbox_evento` (0003) hasta que 0003 los devolvía. Se edita 0002 porque tracking no está desplegado en ningún ambiente.
- Pruebas: la de idempotencia compara la foto de tablas y privilegios de `op_procesamiento` entre corridas y verifica los privilegios sobre `unidad_viaje` e `inbox_evento`; nueva `TestRunConcurrente` con cuatro corridas simultáneas.
- README: cómo se aplican las migraciones al correr con módulos.

**Archivos modificados:**
- `migrations/procesamiento/0002_grants.sql`
- `cmd/migrate/main.go`
- `cmd/migrate/main_test.go`
- `internal/dbtest/dbtest.go`
- `procesamiento/almacen_integration_test.go`
- `.github/workflows/ci.yml`
- `README.md`
- `CHANGELOG.md`

## 2026:12:04 10:00

**Resumen:** `GET /api/v1/viajes/{id}/posiciones` acepta también la audiencia Cliente (contrato `tracer.52`, DEC-159 #16.13) y limita a Interno a una lista de roles permitidos (DT-32 punto 2).

**Cambios:**
- Pin de `api-client-go` de `tracer.51` a `tracer.52`; compila sin renombrados de enum.
- `procesamiento/lectura.go`: audiencia Cliente solo si el `cliente_id` del viaje en `unidad_viaje` es el `tenant` del token; ajeno, inexistente o tenant vacío dan `404` (`ListarDeCliente`). Misma respuesta que Interno. Interno solo pasa con `administrador`, `jefe_operativo`, `monitorista`, `supervisor` y `coordinador` (lista de permitidos, la de `bff`); cualquier otro rol o audiencia, `403`. `tenant_id` y `cliente_id` se comparan como UUID canónico en minúsculas, sin normalizar.
- Pruebas unitarias (cliente dueño 200, ajeno 404, inexistente 404, interno 200, roles 403, rol interno no listado 403, cliente sin tenant 404, cuerpo 404 igual entre ajeno e inexistente, sin token 401) y de integración con Postgres (se saltan sin DSN).
- README: alcance por audiencia (se quita la sección duplicada por una mala unión); la revocación de sesiones sigue pendiente (DT-32).

**Archivos modificados:**
- `go.mod`, `go.sum`
- `procesamiento/lectura.go`
- `procesamiento/lectura_test.go`
- `procesamiento/lectura_integration_test.go`
- `README.md`
- `CHANGELOG.md`

## 2026:12:03 12:49

**Resumen:** Corrección del parser de polling de Motive: la API real envuelve cada vehículo en la clave `vehicle` y el parser no la leía (DEC-159 #3).

**Cambios:**
- Bug: una prueba local de punta a punta contra la API real de Motive devolvió `{"vehicles":[{"vehicle":{...}}],"pagination":{...}}`. `ParsePolling` esperaba el objeto sin envoltura, omitió todos los vehículos como `omitidas_otras` y no guardó ninguna posición. Los fixtures y los servidores falsos reproducían la forma equivocada, por eso las pruebas pasaban.
- `ingest/motive.go`: `ParsePolling` lee `{"vehicle":{...}}` como forma principal. Por tolerancia sigue aceptando el elemento sin envoltura (la API no lo emite). El payload que se conserva es el objeto del vehículo, sin envoltura, en ambas formas.
- Fixtures sintéticos `polling_real`, `polling_ceros` y `polling_opcionales_ausentes` pasan a la forma envuelta. `polling.json` se renombra `polling_sin_envoltura.json` (forma tolerada). Nuevo `polling_dos_vehiculos_envueltos.json`.
- Pruebas: regresión `TestParsePollingEnvolturaVehicleRegresion` (2 vehículos envueltos, 2 posiciones, 0 omitidas); `ClienteMotive` y las pruebas de omitidas ahora responden con la forma envuelta.
- Sin datos reales: todo es sintético.

**Archivos modificados:**
- `ingest/motive.go`
- `ingest/normalizador_test.go`
- `ingest/cliente_motive_test.go`
- `ingest/omitidas_test.go`
- `ingest/testdata/polling_real.json`
- `ingest/testdata/polling_ceros.json`
- `ingest/testdata/polling_opcionales_ausentes.json`
- `ingest/testdata/polling_sin_envoltura.json` (antes `polling.json`)
- `ingest/testdata/polling_dos_vehiculos_envueltos.json`
- `CHANGELOG.md`

## 2026:12:03 12:30

**Resumen:** Lectura interna de posiciones por viaje, `GET /api/v1/viajes/{id}/posiciones` (`listarPosicionesViaje`, contrato `tracer.51`, DEC-159 #16.6 y #16.9).

**Cambios:**
- `procesamiento`: `Lectura` resuelve el viaje en la proyección `unidad_viaje` (nuevo `ProyeccionAsignacion.Viaje`, `NoEncontrado` si no existe → 404), responde `[]` si no está en curso y, si lo está, devuelve la `posicion_actual` de cada unidad de la escolta solo cuando `ViajeEnCurso(unidad)` resuelve a ese mismo viaje; omite las unidades sin posición. Usa los tipos del cliente `procesamiento` de `tracer.51`; nunca expone `vehicle_id`, `gps_id` ni el payload. Errores con la taxonomía de la plataforma; los no previstos salen como 500 genérico y se loguean.
- Seguridad: bearer verificado con `platform-go/auth` (firma, expiración, audiencia). Solo la audiencia `Interno`; `Cliente` recibe 403. Sin autenticador la ruta no se monta.
- `cmd/tracking`: monta la ruta solo en modo completo (hay pool) y con `JWKS_URL`; con `JWKS_URL` exige `JWT_AUDIENCIA_ESPERADA`. Standalone (I5) no cambia.
- **Deuda (revocación de sesiones):** la ruta no consulta revocación; requiere la arista restringida a `identidad`, que `procesamiento` no tiene declarada (`arch-test`: `procesamiento: []`) y no se agrega. `bff` revoca antes de llamar. Documentado en el README.
- `go.mod`/`go.sum`: `pf-pkg-contracts/packages/api-client-go` pasa a `v0.1.0-tracer.51`; `go build ./...` sin renombres de enum. `pf-pkg-platform-go` se queda en `v0.1.9` (trae lo que se usa). CI: `ARCH_TEST_VERSION` pasa a `v0.1.12`.
- Pruebas: unitarias con dobles (404, no en curso, lista con unidades, unidad sin posición, unidad de otro viaje, sin `vehicle_id`/payload, 0 como valor, 401, Cliente 403, ruta sin autenticador, 500 genérico) e integración con Postgres (se salta sin `PROCESAMIENTO_TEST_DB`).

**Archivos modificados:**
- `procesamiento/lectura.go`
- `procesamiento/lectura_test.go`
- `procesamiento/lectura_integration_test.go`
- `procesamiento/asignacion.go`
- `cmd/tracking/main.go`
- `go.mod`
- `go.sum`
- `.github/workflows/ci.yml`
- `README.md`
- `CHANGELOG.md`

## 2026:12:03 18:00

**Resumen:** Corrección de la revisión del PR #10 (DEC-159): un vehículo inválido ya no deja sin posiciones a toda la flota, los logs y errores no llevan ids ni coordenadas, y el log del ciclo muestra los ciclos con error consecutivos.

**Cambios:**
- `ingest`: `ParsePolling` devuelve `(posiciones, Omitidas, error)`. Omite y cuenta por causa (`SinUbicacion`, `CoordenadasInvalidas`, `FechaInvalida`, `Otras`) los vehículos sin `current_location`, con coordenadas o `located_at` inválidos, o con id/forma inválidos. Solo un JSON o envelope malformado de la página es error. `ClienteMotive.Posiciones` conserva lo acumulado y suma los omitidos a `pagination.total`. `ParseWebhookV2` no cambia: un evento es un solo vehículo y sigue fallando.
- `procesamiento`: `ResumenCiclo.Omitidas` y el log del ciclo con total y causas, más `ciclos_error_consecutivos` para que un 401 persistente sea visible. `/ready` no cambia.
- Sin datos sensibles en errores: se quitan el valor de lat/lon de `Normalizar`, el valor de `located_at` y el `vehicle_id` de los errores de `almacen`.
- Pruebas: página mixta (1 válido, 2 omitidos), JSON malformado, paginación con omitidos y un handler de slog capturado que verifica que no aparecen ids, VIN ni coordenadas.

**Archivos modificados:**
- `ingest/motive.go`
- `ingest/normalizador.go`
- `ingest/cliente_motive.go`
- `ingest/omitidas_test.go`
- `ingest/cliente_motive_test.go`
- `ingest/normalizador_test.go`
- `procesamiento/polling.go`
- `procesamiento/polling_test.go`
- `procesamiento/almacen.go`
- `CHANGELOG.md`

## 2026:12:03 12:05

**Resumen:** Corte C de tracking (DEC-159): polling local de Motive, atribución de posiciones a unidad, viaje y cliente, y cableado de DB y bus en `cmd/tracking`. Sin endpoint HTTP de lectura (llega con `tracer.51`).

**Cambios:**
- `ingest`: `ClienteMotive` consulta `GET /v3/vehicle_locations` (`X-API-Key`, `per_page=100`, `page_no` hasta página vacía o `pagination.total`), con timeout de 15 s y sin reintentos. Los errores solo llevan el código HTTP o la causa de red sin URL; la key nunca aparece en errores ni en su representación textual. Reutiliza `ParsePolling`.
- `procesamiento`: `Atribuidor` resuelve `(fuente, vehicle_id)` → `dispositivo_gps` → `unidad_id` → `ViajeEnCurso` y registra con `RegistrarPosicion`. Sin dispositivo o sin unidad queda no atribuida; sin viaje en curso queda con unidad, sin viaje ni cliente.
- `procesamiento`: worker `Polling` (`worker.Worker` de platform-go) con cadencia configurable, reloj y espera inyectables, readiness y drenado. 30 s es solo para la prueba local (DEC-159 #16.9). Cada ciclo loguea solo conteos, sin coordenadas ni VIN.
- `cmd/tracking`: con `DB_PROCESAMIENTO_URL` y `NATS_URL` abre el pool de `op_procesamiento`, suscribe el consumidor durable de la proyección (DT-31: `tracer.51` lo declara en paralelo) y arranca el polling si hay `MOTIVE_API_KEY`. Sin variables mantiene el modo standalone (I5); una configuración parcial falla al arrancar. `/ready` refleja el pool y los workers.
- `go.mod`/`go.sum`: dependencias de `nats.go` (vía `platform-go/bus/nats`); `google/uuid` pasa a directa porque las pruebas ya la usan.
- Pruebas: cliente con `httptest` (paginación, página vacía, tope, key ausente de los errores), atribución con dobles, worker con reloj fijo, e integración con Postgres (se salta sin `PROCESAMIENTO_TEST_DB`) de la atribución de punta a punta.
- Documentación: README con variables y comportamiento; `docs/cargar-correspondencia-local.md` con placeholders para registrar los vehículos de prueba.

**Archivos modificados:**
- `ingest/cliente_motive.go`
- `ingest/cliente_motive_test.go`
- `procesamiento/atribucion.go`
- `procesamiento/atribucion_test.go`
- `procesamiento/atribucion_integration_test.go`
- `procesamiento/polling.go`
- `procesamiento/polling_test.go`
- `cmd/tracking/main.go`
- `docs/cargar-correspondencia-local.md`
- `README.md`
- `go.mod`
- `go.sum`
- `CHANGELOG.md`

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
