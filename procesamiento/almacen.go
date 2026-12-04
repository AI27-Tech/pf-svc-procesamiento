package procesamiento

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
	"github.com/jackc/pgx/v5"
)

// RetencionPosiciones es la permanencia de la serie cruda (DEC-159 #9).
const RetencionPosiciones = 90 * 24 * time.Hour

// VentanaBarrido es cuánto hacia atrás (por received_at) revisa Barrer las
// muestras sin unidad. Cubre la carrera ingesta/evento, que solo deja muestras
// recién recibidas; lo más viejo sin unidad no tiene enlace que lo complete.
const VentanaBarrido = 15 * time.Minute

// Reloj entrega el instante actual. Se inyecta para que la purga y las pruebas
// no dependan de time.Now.
type Reloj interface {
	Ahora() time.Time
}

// RelojFunc adapta una función al puerto Reloj.
type RelojFunc func() time.Time

// Ahora implementa Reloj.
func (f RelojFunc) Ahora() time.Time { return f() }

// Almacen persiste dispositivos y posiciones con el pool del rol
// op_procesamiento (I1). No habla con proveedores: recibe señal normalizada.
type Almacen struct {
	pool  *pgxpool.Pool
	reloj Reloj
}

// NuevoAlmacen construye el almacén. El reloj es obligatorio: la purga no usa
// time.Now directo.
func NuevoAlmacen(pool *pgxpool.Pool, reloj Reloj) *Almacen {
	return &Almacen{pool: pool, reloj: reloj}
}

// Posicion es la muestra normalizada más las referencias que resuelve
// procesamiento. UnidadID, ViajeID y ClienteID son nulos mientras no exista
// atribución; no se inventan.
type Posicion struct {
	ingest.PosicionNormalizada
	GPSID     *string
	UnidadID  *string
	ViajeID   *string
	ClienteID *string
}

const columnasPosicion = `fuente, objeto, vehicle_id, gps_id, unidad_id, viaje_id, cliente_id,
	lat, lon, located_at, received_at, rumbo, velocidad, estado_vehiculo, payload, dedup_key`

// RegistrarPosicion inserta la muestra si su dedup_key no existe y, cuando tiene
// unidad, actualiza el estado vivo. Devuelve false si era duplicada: un
// duplicado no crea una segunda muestra (DEC-159 #4) ni retrocede el estado
// vivo, pero sí completa la atribución que la copia guardada no tenía (DT-38):
// el polling reenvía la última muestra de un vehículo detenido, y la unidad o el
// viaje pueden existir solo después de la primera vez que se guardó.
//
// En un duplicado:
//   - La serie solo gana unidad_id y gps_id, y solo si estaban vacíos: es un
//     hecho técnico (la muestra vino de ese vehículo). viaje_id y cliente_id no
//     se tocan en la serie.
//   - Si la serie ya tiene otra unidad distinta de la de la atribución nueva
//     (el dispositivo cambió), la muestra no es de la unidad nueva: no se toca
//     posicion_actual y se deja un aviso en el log.
//   - posicion_actual se escribe si no hay fila de la unidad, si la fila es esta
//     misma muestra y le faltaba viaje o cliente, o si located_at avanza.
func (a *Almacen) RegistrarPosicion(ctx context.Context, p Posicion) (bool, error) {
	if p.DedupKey == "" {
		return false, platformerrors.NewValidacion("procesamiento: falta dedup_key")
	}
	if p.UnidadID != nil && *p.UnidadID == "" {
		return false, platformerrors.NewValidacion("procesamiento: unidad_id vacío")
	}

	insertada := false
	err := pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		// Registro de vehículos vistos (lista «sin enlazar»); también en un duplicado.
		if _, err := tx.Exec(ctx, `
			INSERT INTO procesamiento.vehiculo_visto (fuente, vehicle_id, number, vin, primera_muestra_en, ultima_muestra_en)
			VALUES ($1, $2, NULLIF($3, ''), NULLIF($4, ''), $5, $5)
			ON CONFLICT (fuente, vehicle_id) DO UPDATE SET
			  number = COALESCE(EXCLUDED.number, procesamiento.vehiculo_visto.number),
			  vin = COALESCE(EXCLUDED.vin, procesamiento.vehiculo_visto.vin),
			  primera_muestra_en = LEAST(procesamiento.vehiculo_visto.primera_muestra_en, EXCLUDED.primera_muestra_en),
			  ultima_muestra_en = GREATEST(procesamiento.vehiculo_visto.ultima_muestra_en, EXCLUDED.ultima_muestra_en)`,
			p.Fuente, p.VehicleID, p.Number, p.VIN, p.ReceivedAt); err != nil {
			return fmt.Errorf("registrar vehículo visto: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO procesamiento.posicion (`+columnasPosicion+`)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
			ON CONFLICT (dedup_key) DO NOTHING`,
			p.Fuente, p.Objeto, p.VehicleID, p.GPSID, p.UnidadID, p.ViajeID, p.ClienteID,
			p.Lat, p.Lon, p.LocatedAt, p.ReceivedAt, p.Rumbo, p.Velocidad, p.EstadoVehiculo, p.Payload, p.DedupKey)
		if err != nil {
			return fmt.Errorf("insertar posición: %w", err)
		}
		insertada = tag.RowsAffected() > 0
		if p.UnidadID == nil {
			return nil
		}
		if !insertada {
			// Un duplicado completa la unidad de la serie solo si faltaba, y
			// devuelve la unidad que la serie tiene para esta muestra.
			var guardada *string
			if err := tx.QueryRow(ctx, `
				WITH completada AS (
					UPDATE procesamiento.posicion
					   SET unidad_id = $2, gps_id = COALESCE(gps_id, $3)
					 WHERE dedup_key = $1 AND unidad_id IS NULL
					RETURNING unidad_id)
				SELECT COALESCE((SELECT unidad_id FROM completada),
				                (SELECT unidad_id FROM procesamiento.posicion WHERE dedup_key = $1))`,
				p.DedupKey, p.UnidadID, p.GPSID).Scan(&guardada); err != nil {
				return fmt.Errorf("completar unidad de la posición: %w", err)
			}
			if guardada != nil && *guardada != *p.UnidadID {
				// La muestra es de otra unidad (el dispositivo cambió): no es
				// posición vigente de la nueva.
				slog.Warn("muestra repetida de otra unidad; no se proyecta",
					slog.String("fuente", p.Fuente), slog.String("vehicle_id", p.VehicleID),
					slog.String("unidad_guardada", *guardada), slog.String("unidad_nueva", *p.UnidadID))
				return nil
			}
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO procesamiento.posicion_actual (`+columnasPosicion+`)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
			ON CONFLICT (unidad_id) DO UPDATE SET
			  fuente = EXCLUDED.fuente,
			  objeto = EXCLUDED.objeto,
			  vehicle_id = EXCLUDED.vehicle_id,
			  gps_id = EXCLUDED.gps_id,
			  viaje_id = EXCLUDED.viaje_id,
			  cliente_id = EXCLUDED.cliente_id,
			  lat = EXCLUDED.lat,
			  lon = EXCLUDED.lon,
			  located_at = EXCLUDED.located_at,
			  received_at = EXCLUDED.received_at,
			  rumbo = EXCLUDED.rumbo,
			  velocidad = EXCLUDED.velocidad,
			  estado_vehiculo = EXCLUDED.estado_vehiculo,
			  payload = EXCLUDED.payload,
			  dedup_key = EXCLUDED.dedup_key
			WHERE EXCLUDED.located_at > procesamiento.posicion_actual.located_at
			   OR (EXCLUDED.dedup_key = procesamiento.posicion_actual.dedup_key
			       AND (procesamiento.posicion_actual.viaje_id IS NULL
			            OR procesamiento.posicion_actual.viaje_id = EXCLUDED.viaje_id)
			       AND ((procesamiento.posicion_actual.viaje_id IS NULL AND EXCLUDED.viaje_id IS NOT NULL)
			         OR (procesamiento.posicion_actual.cliente_id IS NULL AND EXCLUDED.cliente_id IS NOT NULL)))`,
			p.Fuente, p.Objeto, p.VehicleID, p.GPSID, p.UnidadID, p.ViajeID, p.ClienteID,
			p.Lat, p.Lon, p.LocatedAt, p.ReceivedAt, p.Rumbo, p.Velocidad, p.EstadoVehiculo, p.Payload, p.DedupKey)
		if err != nil {
			return fmt.Errorf("actualizar posición actual: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("procesamiento: registrar posición: %w", err)
	}
	return insertada, nil
}

// Barrer completa unidad_id de las muestras sin unidad recibidas dentro de
// VentanaBarrido, con unidad_en. Cierra la carrera entre la ingesta y un evento de
// enlace o de unidad: Resolver corre fuera de la transacción del insert, así que
// una muestra resuelta antes de que el evento confirme y guardada después no la
// ve reatribuir. Idempotente y sin reescribir: solo toca unidad_id NULL (usa
// posicion_sin_unidad_idx). Devuelve cuántas completó. posicion_actual no se toca:
// se corrige cuando el polling repite o renueva la muestra (DT-38).
func (a *Almacen) Barrer(ctx context.Context) (int64, error) {
	tag, err := a.pool.Exec(ctx, `
		UPDATE procesamiento.posicion p SET unidad_id = r.u
		  FROM (SELECT s.dedup_key, procesamiento.unidad_en(s.fuente, s.vehicle_id, s.located_at) AS u
		          FROM procesamiento.posicion s
		         WHERE s.unidad_id IS NULL AND s.received_at > $1) r
		 WHERE p.dedup_key = r.dedup_key AND r.u IS NOT NULL AND p.unidad_id IS NULL`,
		a.reloj.Ahora().Add(-VentanaBarrido))
	if err != nil {
		return 0, fmt.Errorf("procesamiento: barrer muestras sin unidad: %w", err)
	}
	return tag.RowsAffected(), nil
}

// PosicionVigente devuelve la última posición conocida de una unidad.
func (a *Almacen) PosicionVigente(ctx context.Context, unidadID string) (Posicion, error) {
	var p Posicion
	err := a.pool.QueryRow(ctx, `
		SELECT `+columnasPosicion+`
		  FROM procesamiento.posicion_actual
		 WHERE unidad_id = $1`, unidadID).
		Scan(&p.Fuente, &p.Objeto, &p.VehicleID, &p.GPSID, &p.UnidadID, &p.ViajeID, &p.ClienteID,
			&p.Lat, &p.Lon, &p.LocatedAt, &p.ReceivedAt, &p.Rumbo, &p.Velocidad, &p.EstadoVehiculo,
			&p.Payload, &p.DedupKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return Posicion{}, platformerrors.NewNoEncontrado("procesamiento: sin posición vigente para unidad %s", unidadID)
	}
	if err != nil {
		return Posicion{}, fmt.Errorf("procesamiento: leer posición vigente de %s: %w", unidadID, err)
	}
	return p, nil
}

// ReconstruirPosicionActual rehace el estado vivo desde la serie cruda. No
// borra filas: el rol no tiene DELETE sobre posicion_actual. Si una unidad no
// tiene posiciones en la serie, su fila previa se conserva.
func (a *Almacen) ReconstruirPosicionActual(ctx context.Context) error {
	_, err := a.pool.Exec(ctx, `
		INSERT INTO procesamiento.posicion_actual (`+columnasPosicion+`)
		SELECT DISTINCT ON (unidad_id) `+columnasPosicion+`
		  FROM procesamiento.posicion
		 WHERE unidad_id IS NOT NULL
		 ORDER BY unidad_id, located_at DESC, received_at DESC, dedup_key DESC
		ON CONFLICT (unidad_id) DO UPDATE SET
		  fuente = EXCLUDED.fuente,
		  objeto = EXCLUDED.objeto,
		  vehicle_id = EXCLUDED.vehicle_id,
		  gps_id = EXCLUDED.gps_id,
		  viaje_id = EXCLUDED.viaje_id,
		  cliente_id = EXCLUDED.cliente_id,
		  lat = EXCLUDED.lat,
		  lon = EXCLUDED.lon,
		  located_at = EXCLUDED.located_at,
		  received_at = EXCLUDED.received_at,
		  rumbo = EXCLUDED.rumbo,
		  velocidad = EXCLUDED.velocidad,
		  estado_vehiculo = EXCLUDED.estado_vehiculo,
		  payload = EXCLUDED.payload,
		  dedup_key = EXCLUDED.dedup_key
		WHERE EXCLUDED.located_at > procesamiento.posicion_actual.located_at`)
	if err != nil {
		return fmt.Errorf("procesamiento: reconstruir posición actual: %w", err)
	}
	return nil
}

// PurgarPosiciones borra la serie cruda con received_at anterior al corte de
// 90 días. Es el único DELETE del módulo. Devuelve cuántas filas eliminó.
func (a *Almacen) PurgarPosiciones(ctx context.Context) (int64, error) {
	if a.reloj == nil {
		return 0, fmt.Errorf("procesamiento: reloj no configurado")
	}
	corte := corteDePurga(a.reloj.Ahora())
	tag, err := a.pool.Exec(ctx,
		`DELETE FROM procesamiento.posicion WHERE received_at < $1`, corte)
	if err != nil {
		return 0, fmt.Errorf("procesamiento: purgar posiciones: %w", err)
	}
	return tag.RowsAffected(), nil
}

func corteDePurga(ahora time.Time) time.Time {
	return ahora.Add(-RetencionPosiciones)
}

// VehiculoVisto es un vehículo de Motive del que tracking recibió muestras.
// Number y VIN son nil si Motive no los trae. Las marcas son received_at.
type VehiculoVisto struct {
	Fuente           string
	VehicleID        string
	Number           *string
	VIN              *string
	PrimeraMuestraEn time.Time
	UltimaMuestraEn  time.Time
}

// VehiculosSinEnlazar devuelve, en orden ascendente de vehicle_id y después de
// `despues` (vacío = desde el inicio), hasta `limite` vehículos de Motive vistos
// sin enlace VIGENTE ahora, y si hay más (DEC-163 #15). Usa la copia propia del
// enlace: no consulta a catalogos.
func (a *Almacen) VehiculosSinEnlazar(ctx context.Context, despues string, limite int) ([]VehiculoVisto, bool, error) {
	filas, err := a.pool.Query(ctx, `
		SELECT v.fuente, v.vehicle_id, v.number, v.vin, v.primera_muestra_en, v.ultima_muestra_en
		  FROM procesamiento.vehiculo_visto v
		 WHERE v.fuente = 'motive' AND ($1 = '' OR v.vehicle_id COLLATE "C" > $1 COLLATE "C")
		   AND NOT EXISTS (
		     SELECT 1 FROM procesamiento.enlace_motive e
		      WHERE e.fuente = v.fuente AND e.vehicle_id = v.vehicle_id
		        AND e.vigente_desde <= $2 AND (e.vigente_hasta IS NULL OR $2 < e.vigente_hasta))
		 ORDER BY v.vehicle_id COLLATE "C"
		 LIMIT $3`, despues, a.reloj.Ahora(), limite+1)
	if err != nil {
		return nil, false, fmt.Errorf("procesamiento: listar vehículos sin enlazar: %w", err)
	}
	defer filas.Close()
	var out []VehiculoVisto
	for filas.Next() {
		var v VehiculoVisto
		if err := filas.Scan(&v.Fuente, &v.VehicleID, &v.Number, &v.VIN, &v.PrimeraMuestraEn, &v.UltimaMuestraEn); err != nil {
			return nil, false, fmt.Errorf("procesamiento: leer vehículo sin enlazar: %w", err)
		}
		out = append(out, v)
	}
	if err := filas.Err(); err != nil {
		return nil, false, fmt.Errorf("procesamiento: listar vehículos sin enlazar: %w", err)
	}
	if len(out) > limite {
		return out[:limite], true, nil
	}
	return out, false, nil
}
