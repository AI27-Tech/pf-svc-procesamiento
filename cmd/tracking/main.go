// Command tracking es el arranque del desplegable tracking (DEC-159).
//
// Sin variables de módulo corre STANDALONE (I5): solo /health y /ready, sin DB,
// sin bus y sin workers. Con DB_PROCESAMIENTO_URL y NATS_URL cablea el pool del
// rol op_procesamiento, el consumidor durable de las proyecciones (unidad_viaje,
// enlace de Motive y roster), las lecturas GET /api/v1/viajes/{id}/posiciones, GET /api/v1/viajes/{id}/canal y
// GET /api/v1/flota/estado-vivo y GET /api/v1/vehiculos-motive/sin-enlazar (solo si hay JWKS_URL), el detector de
// pérdida de señal con su relay de outbox y, si hay MOTIVE_API_KEY, el polling
// de Motive con atribución de posiciones y la purga diaria de la serie cruda
// (retención de 90 días, DEC-159 #9).
// Las migraciones no las aplica este binario: las corre el bootstrap con
// credencial administrativa (DEC-096).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/registro"
	"github.com/AI27-Tech/pf-pkg-platform-go/auth"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	busdriver "github.com/AI27-Tech/pf-pkg-platform-go/bus/driver"
	"github.com/AI27-Tech/pf-pkg-platform-go/config"
	"github.com/AI27-Tech/pf-pkg-platform-go/observability"
	"github.com/AI27-Tech/pf-pkg-platform-go/outbox"
	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-pkg-platform-go/server"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

// Variables de entorno propias de tracking. Ninguna se imprime: las URLs pueden
// llevar credenciales y MOTIVE_API_KEY es un secreto.
const (
	envDB              = "DB_PROCESAMIENTO_URL"
	envMotiveKey       = "MOTIVE_API_KEY"
	envMotiveBase      = "MOTIVE_API_BASE_URL"
	envMotiveIntervalo = "MOTIVE_POLL_INTERVAL"
	// Cada cuánto el detector evalúa la pérdida de señal (default 5 s).
	envSinSenalIntervalo = "SIN_SENAL_INTERVALO"
	// Verificación del JWT de la lectura de posiciones. La URL del JWKS es la
	// variable estándar de la plataforma (JWKS_URL); la audiencia técnica
	// esperada se llama igual que en bff.
	envAudiencia = "JWT_AUDIENCIA_ESPERADA"
	// Emisor (`iss`) exigido al token, mismo nombre que en core (DEC-188 #2).
	envEmisor = "JWT_ISSUER"
)

// ttlJWKS es el TTL de la caché de claves del verificador, el mismo de bff.
const ttlJWKS = 5 * time.Minute

func main() {
	if err := run(); err != nil {
		slog.Error("tracking terminó con error", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()

	// Standalone no requiere ninguna variable: config.Load sin requeridas da
	// defaults de HTTP_ADDR.
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	shutdownOtel, err := observability.Init(ctx, observability.Config{
		ServiceName: cfg.ServiceName,
		ExporterURL: cfg.OtelExporterURL,
	})
	if err != nil {
		logger.Warn("observabilidad no inicializada", slog.Any("error", err))
	} else {
		defer func() { _ = shutdownOtel(context.Background()) }()
	}

	srv := server.New(cfg.HTTPAddr, server.WithLogger(logger))

	// Con módulos: pool, consumidor y polling. La configuración parcial falla en
	// el arranque en vez de quedar "listo" sin hacer nada.
	dsn, hayBus := os.Getenv(envDB), busConfigurado(os.Getenv)
	var workers []worker.Worker
	switch {
	case dsn == "" && !hayBus:
		logger.Info("arrancando tracking (standalone)", slog.String("service", cfg.ServiceName))
		if os.Getenv(envMotiveKey) != "" {
			logger.Warn("MOTIVE_API_KEY ignorada: el polling requiere " + envDB + " y un bus configurado")
		}
	case dsn == "" || !hayBus:
		return fmt.Errorf("configuración parcial: %s y el bus (%s con NATS, o %s=aws o memory) deben definirse juntos", envDB, busdriver.EnvNATSURL, busdriver.EnvDriver)
	default:
		logger.Info("arrancando tracking (con módulos)", slog.String("service", cfg.ServiceName))
		pool, err := pgxpool.New(ctx, migrations.Rol, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		srv.Registry().RegisterCheck("db_procesamiento", pool.CheckFunc())

		puertos, cerrarBus, err := abrirBus(ctx, os.Getenv)
		if err != nil {
			return err
		}
		defer cerrarBus()

		workers, err = construirWorkers(pool, puertos, srv, cfg.JWKSURL, logger)
		if err != nil {
			return err
		}
	}

	grupoCtx, parar := context.WithCancel(ctx)
	defer parar()
	grupo := make(chan error, 1)
	go func() { grupo <- worker.RunGroup(grupoCtx, srv.Registry(), workers...) }()

	servidor := make(chan error, 1)
	srv.MarkReady()
	go func() { servidor <- srv.Start(ctx) }()

	// Termina quien salga primero: una señal de apagado (el servidor drena) o la
	// caída de un worker. En ambos casos se cancela el grupo y se espera su drenado.
	var errServidor, errGrupo error
	select {
	case errServidor = <-servidor:
		parar()
		errGrupo = <-grupo
	case errGrupo = <-grupo:
		if errGrupo == nil {
			// Sin workers (standalone) RunGroup vuelve de inmediato: solo sirve HTTP.
			errServidor = <-servidor
			break
		}
		parar()
		errServidor = nil // el proceso sale con error; el servidor muere con él
	}
	return errors.Join(errServidor, errGrupo)
}

// construirWorkers arma el consumidor de asignación, monta la lectura de
// posiciones y, si hay API key, el polling.
func construirWorkers(pool *pgxpool.Pool, puertos busdriver.Puertos, srv *server.Server, jwksURL string, logger *slog.Logger) ([]worker.Worker, error) {
	reloj := procesamiento.RelojFunc(func() time.Time { return time.Now().UTC() })
	almacen := procesamiento.NuevoAlmacen(pool, reloj)
	// Versión de datos del proceso (DEC-176 #1): la suben el polling y las
	// proyecciones y con ella se invalida la caché del mapa. Debe ser UNA sola.
	version := new(atomic.Uint64)
	proyeccion := procesamiento.NuevaProyeccionAsignacion(pool, version)
	enlaces := procesamiento.NuevaProyeccionEnlace(pool, version)

	// Un solo durable `procesamiento` para viaje.* y los eventos del enlace y del
	// roster (E2-T12): el durable es por nombre de módulo.
	parametros := procesamiento.NuevaProyeccionParametro(pool)
	consumidor, err := procesamiento.Suscribir(puertos.Subscriber, proyeccion, enlaces, parametros)
	if err != nil {
		return nil, fmt.Errorf("suscribir proyecciones: %w", err)
	}
	detector, polling, canal, err := armarSinSenal(pool, proyeccion, almacen, enlaces, reloj, version, logger)
	if err != nil {
		return nil, err
	}
	relay := outbox.NewRelay("outbox-relay:procesamiento", pool, puertos.Publisher, outbox.RelayOpciones{})
	purga, err := procesamiento.NuevaPurga(almacen.PurgarPosiciones, logger)
	if err != nil {
		return nil, err
	}
	workers := workersDeTracking(consumidor, detector, relay, purga, polling)

	lectura := procesamiento.NuevaLectura(proyeccion, almacen, version, logger)
	lecturaCanal := procesamiento.NuevaLecturaCanal(proyeccion, almacen, canal, version, logger)
	flota := procesamiento.NuevaLecturaFlota(proyeccion, lectura, lecturaCanal, canal, reloj, logger)
	if err := montarLectura(srv, lectura, procesamiento.NuevaLecturaSinEnlazar(almacen, logger), lecturaCanal, flota, jwksURL, logger); err != nil {
		return nil, err
	}
	return workers, nil
}

// workersDeTracking junta los workers del servicio. El polling es nil sin
// MOTIVE_API_KEY y entonces no se agrega.
func workersDeTracking(consumidor worker.Worker, detector *procesamiento.Detector, relay worker.Worker, purga *procesamiento.Purga, polling *procesamiento.Polling) []worker.Worker {
	workers := []worker.Worker{consumidor, detector, relay, purga}
	if polling != nil {
		workers = append(workers, polling)
	}
	return workers
}

// armarSinSenal crea el detector y, si hay API key, el polling, y los une por UN
// mismo SondeoExitoso: el polling lo marca y el detector mide contra él. polling
// es nil sin MOTIVE_API_KEY y entonces el detector no evalúa nunca (se avisa).
// El canal (E2-T15) comparte ese mismo sondeo y lo ven el detector y la lectura.
func armarSinSenal(pool *pgxpool.Pool, proyeccion *procesamiento.ProyeccionAsignacion, almacen *procesamiento.Almacen, enlaces *procesamiento.ProyeccionEnlace, reloj procesamiento.Reloj, version *atomic.Uint64, logger *slog.Logger) (*procesamiento.Detector, *procesamiento.Polling, *procesamiento.Canal, error) {
	// Alerta de pérdida de señal (E2-T14): el detector escribe sin_senal.* en el
	// outbox y el relay lo publica al bus. Mide la edad de cada muestra contra el
	// último sondeo exitoso de Motive: sin polling (o con Motive caído) no evalúa.
	sondeo := &procesamiento.SondeoExitoso{}
	var intervaloDetector time.Duration
	if v := os.Getenv(envSinSenalIntervalo); v != "" {
		var err error
		if intervaloDetector, err = time.ParseDuration(v); err != nil {
			return nil, nil, nil, fmt.Errorf("%s no es una duración válida", envSinSenalIntervalo)
		}
	}
	detector, err := procesamiento.NuevoDetector(pool, proyeccion, almacen, reloj, sondeo, intervaloDetector, logger)
	if err != nil {
		return nil, nil, nil, err
	}

	canal, err := procesamiento.NuevoCanal(sondeo, reloj, logger)
	if err != nil {
		return nil, nil, nil, err
	}
	detector.Canal = canal

	key := os.Getenv(envMotiveKey)
	if key == "" {
		logger.Warn("sin MOTIVE_API_KEY: el polling de Motive no se arranca y el detector de sin señal no evaluará nunca")
		return detector, nil, canal, nil
	}
	cliente, err := ingest.NuevoClienteMotive(key, os.Getenv(envMotiveBase), nil)
	if err != nil {
		return nil, nil, nil, err
	}
	// 30 s es SOLO para la prueba local (DEC-159 #16.9). La meta de producción es
	// <= 15 s por polling, hasta que el
	// webhook (con AWS) reemplace la consulta periódica.
	intervalo := procesamiento.IntervaloPollingPrueba
	if v := os.Getenv(envMotiveIntervalo); v != "" {
		if intervalo, err = time.ParseDuration(v); err != nil {
			return nil, nil, nil, fmt.Errorf("%s no es una duración válida", envMotiveIntervalo)
		}
	}
	if intervalo > procesamiento.IntervaloPollingMeta {
		logger.Warn("cadencia de polling por encima de la meta de producción para la alerta de sin señal",
			slog.Duration("intervalo", intervalo), slog.Duration("meta", procesamiento.IntervaloPollingMeta))
	}
	polling, err := procesamiento.NuevoPolling(cliente, procesamiento.NuevoAtribuidor(almacen, enlaces, proyeccion), intervalo, reloj, version, logger)
	if err != nil {
		return nil, nil, nil, err
	}
	polling.Barrido = almacen.Barrer
	polling.Sondeo = sondeo
	logger.Info("polling de Motive habilitado", slog.Duration("intervalo", intervalo))
	return detector, polling, canal, nil
}

// abrirBus abre el transporte del bus según BUS_DRIVER. Solo el bus durable: tracking
// publica su outbox y consume, no difunde a las réplicas, así que con aws no necesita
// Redis (SinDifusion). Los errores de Abrir no repiten URLs con credenciales.
func abrirBus(ctx context.Context, getenv func(string) string) (busdriver.Puertos, func(), error) {
	p, cerrar, err := busdriver.Abrir(ctx, registroDelBus(), getenv, busdriver.SinDifusion())
	if err != nil {
		return busdriver.Puertos{}, func() {}, fmt.Errorf("abrir el bus: %w", err)
	}
	return p, cerrar, nil
}

// busConfigurado indica si hay bus: con el driver por defecto (nats), NATS_URL; con
// aws o memory, el propio BUS_DRIVER (busdriver.Abrir valida lo demás). Sin DB ni bus
// tracking arranca standalone; definir solo uno de los dos es error de arranque.
func busConfigurado(getenv func(string) string) bool {
	switch strings.TrimSpace(getenv(busdriver.EnvDriver)) {
	case "", "nats":
		return getenv(busdriver.EnvNATSURL) != ""
	default:
		return true
	}
}

// registroDelBus traduce el registro contractual al molde que pide el bus.
func registroDelBus() bus.Registry {
	tipos := make([]bus.TipoRegistrado, 0, len(registro.Tipos))
	for _, t := range registro.Tipos {
		tipos = append(tipos, bus.TipoRegistrado{Tipo: t.Tipo, Version: int(t.Version)})
	}
	return bus.NuevoRegistry(tipos)
}

// montarLectura expone GET /api/v1/viajes/{id}/posiciones, GET
// /api/v1/viajes/{id}/canal, GET /api/v1/flota/estado-vivo y GET /api/v1/vehiculos-motive/sin-enlazar solo si hay con qué
// verificar el JWT: sin JWKS_URL la ruta NO se monta (falla cerrada, nunca
// abierta) y se avisa en el log; con JWKS_URL la audiencia esperada es
// obligatoria. Así el despliegue existente sin auth sigue arrancando con la
// ingesta y la proyección, sin exponer posiciones sin autenticar.
func montarLectura(srv *server.Server, lectura *procesamiento.Lectura, sinEnlazar *procesamiento.LecturaSinEnlazar, canal *procesamiento.LecturaCanal, flota *procesamiento.LecturaFlota, jwksURL string, logger *slog.Logger) error {
	if jwksURL == "" {
		logger.Warn("sin " + config.EnvJWKSURL + ": la lectura de posiciones no se monta")
		return nil
	}
	audiencia := os.Getenv(envAudiencia)
	if audiencia == "" {
		return fmt.Errorf("configuración parcial: %s requiere %s", config.EnvJWKSURL, envAudiencia)
	}
	verificador := nuevoVerificador(jwksURL, audiencia, os.Getenv(envEmisor), logger)
	lectura.Routes(srv.Mux(), verificador)
	sinEnlazar.Routes(srv.Mux(), verificador)
	canal.Routes(srv.Mux(), verificador)
	flota.Routes(srv.Mux(), verificador)
	return nil
}

// nuevoVerificador arma el verificador de la lectura. La plataforma ya rechaza
// el ID token de Cognito (`token_use` distinto de `access`); no se usa
// ConTokenUseAccess porque Keycloak (local) no emite `token_use`. Con emisor
// exige ese `iss`; sin él arranca igual y lo avisa (DEC-188 #2).
// shortcut: sin JWT_ISSUER no se revisa el `iss`, volverlo obligatorio cuando
// infraestructura lo agregue a los despliegues.
func nuevoVerificador(jwksURL, audiencia, emisor string, logger *slog.Logger) *auth.Verifier {
	if emisor == "" {
		logger.Warn("sin " + envEmisor + ": la lectura no revisa el emisor (iss) del token")
		return auth.NewVerifier(jwksURL, audiencia, ttlJWKS)
	}
	return auth.NewVerifier(jwksURL, audiencia, ttlJWKS, auth.ConEmisor(emisor))
}
