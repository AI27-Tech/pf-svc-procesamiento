package procesamiento

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	eventosv1 "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/eventos/ai27/eventos/v1"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/inbox"
	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/encoding/protojson"
)

// Tipos de evento que arman la copia del enlace y del roster (E2-T12, DEC-163 #16).
const (
	TipoEnlaceMotive = "enlace_motive.cambiado"
	TipoUnidad       = "unidad.cambiada"
)

// TiposEnlace son los eventos que consume ProyeccionEnlace.
var TiposEnlace = []string{TipoEnlaceMotive, TipoUnidad}

// Enlace es una vigencia del enlace de un vehículo de Motive con un vehículo del
// catálogo: [VigenteDesde, VigenteHasta); VigenteHasta nil = abierta.
type Enlace struct {
	EnlaceID     string
	Fuente       string
	VehicleID    string
	VehiculoID   string
	VigenteDesde time.Time
	VigenteHasta *time.Time
	Causa        string
	CambiadoEn   time.Time
}

// EstadoUnidad es un estado de una unidad del roster en cambiada_en.
type EstadoUnidad struct {
	UnidadID   string
	VehiculoID string
	Activa     bool
	CambiadaEn time.Time
}

// decodificador acepta el JSON del bus en snake_case o camelCase (protojson) y
// tolera campos nuevos de una versión posterior del contrato.
var decodificador = protojson.UnmarshalOptions{DiscardUnknown: true}

// DecodificarEnlace lee un enlace_motive.cambiado y exige lo que la copia necesita.
func DecodificarEnlace(payload []byte) (Enlace, error) {
	var m eventosv1.EnlaceMotiveCambiado
	if err := decodificador.Unmarshal(payload, &m); err != nil {
		return Enlace{}, fmt.Errorf("%w: %s: %v", ErrPayloadInvalido, TipoEnlaceMotive, err)
	}
	e := Enlace{
		EnlaceID: m.GetEnlaceId(), Fuente: m.GetFuente(), VehicleID: m.GetVehicleId(),
		VehiculoID: m.GetVehiculoId(), Causa: m.GetCausa(),
	}
	faltan := func(campo string) (Enlace, error) {
		return Enlace{}, fmt.Errorf("%w: %s sin %s", ErrPayloadInvalido, TipoEnlaceMotive, campo)
	}
	switch {
	case e.EnlaceID == "":
		return faltan("enlace_id")
	case e.Fuente == "":
		return faltan("fuente")
	case e.VehicleID == "":
		return faltan("vehicle_id")
	case e.VehiculoID == "":
		return faltan("vehiculo_id")
	case m.GetVigenteDesde() == nil:
		return faltan("vigente_desde")
	case m.GetCambiadoEn() == nil:
		return faltan("cambiado_en")
	}
	e.VigenteDesde, e.CambiadoEn = m.GetVigenteDesde().AsTime(), m.GetCambiadoEn().AsTime()
	if h := m.GetVigenteHasta(); h != nil {
		hasta := h.AsTime()
		if hasta.Before(e.VigenteDesde) {
			return Enlace{}, fmt.Errorf("%w: %s con vigente_hasta anterior a vigente_desde", ErrPayloadInvalido, TipoEnlaceMotive)
		}
		e.VigenteHasta = &hasta
	}
	return e, nil
}

// DecodificarEstadoUnidad lee un unidad.cambiada y exige lo que la copia necesita.
func DecodificarEstadoUnidad(payload []byte) (EstadoUnidad, error) {
	var m eventosv1.UnidadCambiada
	if err := decodificador.Unmarshal(payload, &m); err != nil {
		return EstadoUnidad{}, fmt.Errorf("%w: %s: %v", ErrPayloadInvalido, TipoUnidad, err)
	}
	switch {
	case m.GetUnidadId() == "":
		return EstadoUnidad{}, fmt.Errorf("%w: %s sin unidad_id", ErrPayloadInvalido, TipoUnidad)
	case m.GetVehiculoId() == "":
		return EstadoUnidad{}, fmt.Errorf("%w: %s sin vehiculo_id", ErrPayloadInvalido, TipoUnidad)
	case m.GetCambiadaEn() == nil:
		return EstadoUnidad{}, fmt.Errorf("%w: %s sin cambiada_en", ErrPayloadInvalido, TipoUnidad)
	}
	return EstadoUnidad{UnidadID: m.GetUnidadId(), VehiculoID: m.GetVehiculoId(), Activa: m.GetActiva(), CambiadaEn: m.GetCambiadaEn().AsTime()}, nil
}

// ProyeccionEnlace mantiene enlace_motive y unidad_estado con el pool del rol
// op_procesamiento y resuelve la unidad de una muestra de Motive.
type ProyeccionEnlace struct {
	pool  *pgxpool.Pool
	reloj Reloj
	// version es la versión de datos que invalida la caché del mapa (DEC-175 #1).
	version *atomic.Uint64
}

// NuevaProyeccionEnlace construye la proyección sobre el pool del módulo, con el
// reloj del sistema. version es la versión de datos del proceso (obligatoria):
// sube con cada evento aplicado.
func NuevaProyeccionEnlace(pool *pgxpool.Pool, version *atomic.Uint64) *ProyeccionEnlace {
	return &ProyeccionEnlace{pool: pool, reloj: RelojFunc(time.Now), version: version}
}

// ConReloj cambia el reloj con el que se decide qué vehículo tiene vigente una
// unidad «ahora» al reponer su posición actual. Para pruebas.
func (p *ProyeccionEnlace) ConReloj(r Reloj) *ProyeccionEnlace {
	p.reloj = r
	return p
}

// Suscribir crea el ÚNICO consumidor durable `procesamiento`: viaje.*, los dos
// eventos del enlace y parametro.cambiado. El durable es por nombre de módulo, así que dos
// suscripciones con el mismo nombre se pisarían los filtros. La raíz arranca el
// worker devuelto.
func Suscribir(sub bus.Subscriber, viajes *ProyeccionAsignacion, enlaces *ProyeccionEnlace, parametros *ProyeccionParametro) (worker.Worker, error) {
	tipos := append(append(slices.Clone(TiposViaje), TiposEnlace...), TipoParametro)
	return sub.Subscribe(Consumidor, bus.SensibilidadAmplia, tipos, despachar(viajes, enlaces, parametros))
}

// despachar entrega cada tipo a su proyección. Un payload inválido o un tipo sin
// proyección no se arregla reintentando, y con MaxAckPending 1 cada reintento
// detiene viaje.* hasta agotar los intentos. platform-go/bus no distingue error
// permanente (todo error es Nak hasta MaxIntentos), así que se acusa con un log
// sin payload. No queda en cuarentena: el log es el único rastro.
func despachar(viajes *ProyeccionAsignacion, enlaces *ProyeccionEnlace, parametros *ProyeccionParametro) bus.Handler {
	return func(ctx context.Context, s bus.Sobre) error {
		proyectar := viajes.Procesar
		switch {
		case slices.Contains(TiposEnlace, s.Tipo):
			proyectar = enlaces.Procesar
		case s.Tipo == TipoParametro:
			proyectar = parametros.Procesar
		}
		err := proyectar(ctx, s)
		for _, permanente := range []error{ErrPayloadInvalido, ErrTipoNoSoportado} {
			if errors.Is(err, permanente) {
				slog.ErrorContext(ctx, "evento descartado: no es reintentable",
					slog.String("tipo", s.Tipo), slog.String("evento_id", s.EventoID), slog.String("motivo", permanente.Error()))
				return nil
			}
		}
		return err
	}
}

// Procesar procesa un evento del enlace o del roster. Devuelve el error tal cual;
// despachar decide cuáles son permanentes y cuáles se reintentan.
func (p *ProyeccionEnlace) Procesar(ctx context.Context, s bus.Sobre) error {
	switch s.Tipo {
	case TipoEnlaceMotive:
		e, err := DecodificarEnlace(s.Payload)
		if err != nil {
			return err
		}
		return p.enTx(ctx, s, func(tx pgx.Tx) error { return aplicarEnlace(ctx, tx, e, p.reloj.Ahora()) })
	case TipoUnidad:
		u, err := DecodificarEstadoUnidad(s.Payload)
		if err != nil {
			return err
		}
		return p.enTx(ctx, s, func(tx pgx.Tx) error { return aplicarEstadoUnidad(ctx, tx, u, p.reloj.Ahora()) })
	}
	return fmt.Errorf("%w: %s", ErrTipoNoSoportado, s.Tipo)
}

// enTx registra el evento_id en el inbox y corre fn en UNA transacción. Al
// terminar sin error sube la versión de datos (también con un duplicado, que es
// no-op: solo cuesta releer una vez).
func (p *ProyeccionEnlace) enTx(ctx context.Context, s bus.Sobre, fn func(pgx.Tx) error) error {
	if err := conInbox(ctx, p.pool, s, fn); err != nil {
		return err
	}
	p.version.Add(1) // después del commit: quien lea con la versión nueva ve el cambio
	return nil
}

// conInbox registra el evento_id en el inbox y corre fn en UNA transacción. Un
// duplicado es no-op. Si fn falla, el alta del inbox se revierte y el reintento
// lo vuelve a intentar.
func conInbox(ctx context.Context, pool *pgxpool.Pool, s bus.Sobre, fn func(pgx.Tx) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("procesamiento: abrir tx: %w", err)
	}
	defer tx.Rollback(ctx)
	// platform-go/inbox escribe en `inbox_evento` sin calificar (ver Aplicar de la asignación).
	if _, err := tx.Exec(ctx, `SELECT set_config('search_path', $1, true)`, "procesamiento"); err != nil {
		return fmt.Errorf("procesamiento: fijar search_path: %w", err)
	}
	if err := inbox.Registrar(ctx, tx, s.EventoID, s.Tipo, Consumidor); err != nil {
		if errors.Is(err, inbox.ErrYaProcesado) {
			return nil
		}
		return fmt.Errorf("procesamiento: registrar inbox: %w", err)
	}
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("procesamiento: commit: %w", err)
	}
	return nil
}

// aplicarEnlace guarda la vigencia si su cambiado_en es más reciente que la
// guardada; con el mismo cambiado_en gana la cerrada (una vigencia cerrada no se
// reabre). Reentregar o republicar la misma no cambia nada. No depende del orden
// de llegada: la resolución es por intervalos. Después completa la unidad de las
// muestras que ya estaban guardadas sin ella.
func aplicarEnlace(ctx context.Context, tx pgx.Tx, e Enlace, ahora time.Time) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO procesamiento.enlace_motive
		  (enlace_id, fuente, vehicle_id, vehiculo_id, vigente_desde, vigente_hasta, causa, cambiado_en)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (enlace_id) DO UPDATE SET
		  fuente = EXCLUDED.fuente, vehicle_id = EXCLUDED.vehicle_id, vehiculo_id = EXCLUDED.vehiculo_id,
		  vigente_desde = EXCLUDED.vigente_desde, vigente_hasta = EXCLUDED.vigente_hasta,
		  causa = EXCLUDED.causa, cambiado_en = EXCLUDED.cambiado_en
		WHERE EXCLUDED.cambiado_en > procesamiento.enlace_motive.cambiado_en
		   OR (EXCLUDED.cambiado_en = procesamiento.enlace_motive.cambiado_en
		       AND procesamiento.enlace_motive.vigente_hasta IS NULL AND EXCLUDED.vigente_hasta IS NOT NULL)`,
		e.EnlaceID, e.Fuente, e.VehicleID, e.VehiculoID, e.VigenteDesde, e.VigenteHasta, e.Causa, e.CambiadoEn); err != nil {
		return fmt.Errorf("procesamiento: guardar enlace %s: %w", e.EnlaceID, err)
	}
	if err := reatribuir(ctx, tx, e.VehiculoID, e.VigenteDesde); err != nil {
		return err
	}
	// Las unidades que han tenido este vehículo: la que lo tiene vigente ahora
	// recibe su última muestra como posición actual (DEC-165 #4).
	filas, err := tx.Query(ctx, `SELECT DISTINCT unidad_id FROM procesamiento.unidad_estado WHERE vehiculo_id = $1 ORDER BY unidad_id`, e.VehiculoID)
	if err != nil {
		return fmt.Errorf("procesamiento: unidades del vehículo %s: %w", e.VehiculoID, err)
	}
	unidades, err := pgx.CollectRows(filas, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("procesamiento: unidades del vehículo %s: %w", e.VehiculoID, err)
	}
	for _, u := range unidades {
		if err := reponerPosicionActual(ctx, tx, u, ahora); err != nil {
			return err
		}
	}
	return nil
}

// aplicarEstadoUnidad agrega el estado a la secuencia (idempotente por
// unidad_id + cambiada_en, aunque llegue desordenado), completa la unidad de
// las muestras guardadas sin ella y repone la posición actual de la unidad.
func aplicarEstadoUnidad(ctx context.Context, tx pgx.Tx, u EstadoUnidad, ahora time.Time) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO procesamiento.unidad_estado (unidad_id, vehiculo_id, activa, cambiada_en)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (unidad_id, cambiada_en) DO NOTHING`,
		u.UnidadID, u.VehiculoID, u.Activa, u.CambiadaEn); err != nil {
		return fmt.Errorf("procesamiento: guardar estado de la unidad %s: %w", u.UnidadID, err)
	}
	if !u.Activa {
		return nil // soltar un vehículo nunca atribuye muestras
	}
	if err := reatribuir(ctx, tx, u.VehiculoID, u.CambiadaEn); err != nil {
		return err
	}
	return reponerPosicionActual(ctx, tx, u.UnidadID, ahora)
}

// reatribuir completa unidad_id de las muestras con located_at >= desde que se
// guardaron sin unidad, dentro de alguna vigencia de un enlace de ese vehículo
// del catálogo. Acotar a las vigencias (no solo a desde) deja fuera el historial
// de otros periodos, porque corre en la transacción del único mensaje en vuelo
// y detiene viaje.* mientras dura. SOLO toca unidad_id NULL: una posición que ya
// tenía unidad conserva la de entonces (DEC-163 #8). posicion_actual no se toca
// aquí: se completa cuando el polling repite o renueva la muestra (DT-38).
func reatribuir(ctx context.Context, tx pgx.Tx, vehiculoID string, desde time.Time) error {
	if _, err := tx.Exec(ctx, `
		UPDATE procesamiento.posicion p SET unidad_id = r.u
		  FROM (SELECT DISTINCT s.dedup_key, procesamiento.unidad_en(s.fuente, s.vehicle_id, s.located_at) AS u
		          FROM procesamiento.enlace_motive e
		          JOIN procesamiento.posicion s
		            ON s.fuente = e.fuente AND s.vehicle_id = e.vehicle_id AND s.unidad_id IS NULL
		           AND s.located_at >= GREATEST(e.vigente_desde, $2)
		           AND (e.vigente_hasta IS NULL OR s.located_at < e.vigente_hasta)
		         WHERE e.vehiculo_id = $1) r
		 WHERE p.dedup_key = r.dedup_key AND r.u IS NOT NULL AND p.unidad_id IS NULL`,
		vehiculoID, desde); err != nil {
		return fmt.Errorf("procesamiento: reatribuir muestras del vehículo %s: %w", vehiculoID, err)
	}
	return nil
}

// Resolver atribuye una muestra en el instante t (su located_at, no received_at).
// Devuelve nil si en ese instante no hay enlace o la unidad no es vigente.
func (p *ProyeccionEnlace) Resolver(ctx context.Context, fuente, vehicleID string, t time.Time) (*string, error) {
	var u *string
	if err := p.pool.QueryRow(ctx, `SELECT procesamiento.unidad_en($1, $2, $3)`, fuente, vehicleID, t).Scan(&u); err != nil {
		return nil, fmt.Errorf("procesamiento: resolver unidad de %s/%s: %w", fuente, vehicleID, err)
	}
	return u, nil
}
