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
	"github.com/jackc/pgx/v5/pgconn"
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
	lat, lon, located_at, received_at, rumbo, velocidad, estado_vehiculo, direccion, payload, dedup_key`

// vehiculoVigenteSQL resuelve el vehículo de Motive que una unidad tiene
// vigente en $2 (fuente, vehicle_id): su estado más reciente con cambiada_en <=
// $2, activo, con un enlace vigente de su vehículo en $2. Exige además que
// unidad_en devuelva esa misma unidad, para que un vehículo en disputa entre dos
// unidades solo cuente para la que gana. Sin fila: la unidad no tiene vehículo
// vigente. $1 = unidad_id (TEXT), $2 = instante (TIMESTAMPTZ).
const vehiculoVigenteSQL = `
	SELECT e.fuente, e.vehicle_id
	  FROM (SELECT s.vehiculo_id, s.activa FROM procesamiento.unidad_estado s
	         WHERE s.unidad_id = $1 AND s.cambiada_en <= $2::timestamptz
	         ORDER BY s.cambiada_en DESC LIMIT 1) u
	  JOIN procesamiento.enlace_motive e
	    ON e.vehiculo_id = u.vehiculo_id AND e.vigente_desde <= $2::timestamptz
	   AND (e.vigente_hasta IS NULL OR $2::timestamptz < e.vigente_hasta)
	 WHERE u.activa AND procesamiento.unidad_en(e.fuente, e.vehicle_id, $2::timestamptz) = $1
	 ORDER BY e.vigente_desde DESC, e.enlace_id DESC
	 LIMIT 1`

// PosicionDeOtroCliente dice si la muestra p cayó dentro del servicio de un
// cliente distinto de clienteID (DEC-165 #4 más una cota de privacidad entre
// clientes). La audiencia Cliente no la ve; Interna no usa esta consulta.
//
// Un viaje de otro cliente cubre a la unidad en [asignada_en de la unidad,
// fin): si está en curso, fin es infinito (la ventana sigue abierta); si
// terminó (estado terminal), fin es su estado_en, EXCLUSIVO; si aún no sale
// (ASIGNADO, APTO_PARA_SALIDA y demás no terminales fuera de curso) no cubre
// nada. El inicio es inclusivo. Se revisan dos unidades: la que se consulta y
// la que tenía el vehículo cuando se tomó la muestra (unidad_en en located_at),
// porque un vehículo que pasa de una unidad a otra trae la muestra del servicio
// de la anterior. Solo conoce la escolta VIGENTE de cada viaje: una unidad que
// salió por reasignación ya no cuenta.
func (a *Almacen) PosicionDeOtroCliente(ctx context.Context, unidadID, clienteID string, p Posicion) (bool, error) {
	var otro bool
	err := a.pool.QueryRow(ctx, `
		SELECT EXISTS (
		  SELECT 1
		    FROM unnest(ARRAY[$1, procesamiento.unidad_en($4, $5, $3::timestamptz)]) AS c(u)
		    JOIN procesamiento.unidad_viaje v ON c.u = ANY(v.unidades_ids)
		   WHERE v.cliente_id <> $2
		     AND (v.asignada_en->>c.u)::timestamptz <= $3::timestamptz
		     AND (v.estado = ANY($6) OR (v.estado = ANY($7) AND $3::timestamptz < v.estado_en)))`,
		unidadID, clienteID, p.LocatedAt, p.Fuente, p.VehicleID, estadosEnCurso, estadosTerminales).Scan(&otro)
	if err != nil {
		return false, fmt.Errorf("procesamiento: consultar servicio de otro cliente de la unidad %s: %w", unidadID, err)
	}
	return otro, nil
}

// ejecutor es lo que comparten pgx.Tx y el pool para correr una sentencia.
type ejecutor interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// reponerPosicionActual deja en posicion_actual de la unidad la ÚLTIMA muestra
// del vehículo que la unidad tiene vigente en `ahora`, aunque esa muestra sea
// anterior al enlace o no tenga unidad en la serie (DEC-165 #4). Deja viaje_id y
// cliente_id en NULL: una muestra que puede tener días no es "del viaje en curso
// ahora", y el tenant del cliente sale de unidad_viaje, no de esta fila. No toca
// la serie.
//
// Reemplaza la fila si es de OTRO vehículo (aunque su located_at sea mayor: ya no
// es de la unidad), si la muestra es más reciente, o si es la misma y le faltaba
// dirección. Nunca retrocede el located_at de una fila del mismo
// vehículo, y repetirla no cambia nada. Sin vehículo vigente o sin muestras no
// escribe nada.
func reponerPosicionActual(ctx context.Context, q ejecutor, unidadID string, ahora time.Time) error {
	_, err := q.Exec(ctx, `
		WITH v AS (`+vehiculoVigenteSQL+`),
		m AS (SELECT p.* FROM procesamiento.posicion p
		        JOIN v ON p.fuente = v.fuente AND p.vehicle_id = v.vehicle_id
		       ORDER BY p.located_at DESC, p.received_at DESC, p.dedup_key DESC
		       LIMIT 1)
		INSERT INTO procesamiento.posicion_actual AS pa
		  (unidad_id, fuente, objeto, vehicle_id, gps_id, viaje_id, cliente_id, lat, lon,
		   located_at, received_at, rumbo, velocidad, estado_vehiculo, direccion, payload, dedup_key)
		SELECT $1, m.fuente, m.objeto, m.vehicle_id, m.gps_id, NULL, NULL, m.lat, m.lon,
		       m.located_at, m.received_at, m.rumbo, m.velocidad, m.estado_vehiculo, m.direccion, m.payload, m.dedup_key
		  FROM m
		ON CONFLICT (unidad_id) DO UPDATE SET `+actualizarPosicionActual+`
		WHERE (pa.fuente, pa.vehicle_id) IS DISTINCT FROM (EXCLUDED.fuente, EXCLUDED.vehicle_id)
		   OR `+mejoraPosicionActual,
		unidadID, ahora)
	if err != nil {
		return fmt.Errorf("procesamiento: reponer posición actual de la unidad %s: %w", unidadID, err)
	}
	return nil
}

// actualizarPosicionActual asigna las columnas de la muestra a la fila vigente.
const actualizarPosicionActual = `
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
		  direccion = EXCLUDED.direccion,
		  payload = EXCLUDED.payload,
		  dedup_key = EXCLUDED.dedup_key`

// avanzaPosicionActual es cuándo una muestra del MISMO vehículo reemplaza la
// fila entera: es más reciente.
const avanzaPosicionActual = `EXCLUDED.located_at > pa.located_at`

// completaPosicionActual es cuándo la MISMA muestra (misma dedup_key) trae viaje,
// cliente o dirección que la fila no tiene. Solo reponerPosicionActual la usa
// para reemplazar la fila, porque ahí la fuente es la propia serie. Un duplicado
// de RegistrarPosicion no reemplaza: completa con completarPosicionActual.
const completaPosicionActual = `(EXCLUDED.dedup_key = pa.dedup_key
		       AND (pa.viaje_id IS NULL OR pa.viaje_id = EXCLUDED.viaje_id)
		       AND ((pa.viaje_id IS NULL AND EXCLUDED.viaje_id IS NOT NULL)
		         OR (pa.cliente_id IS NULL AND EXCLUDED.cliente_id IS NOT NULL)
		         OR (pa.direccion IS NULL AND EXCLUDED.direccion IS NOT NULL)))`

const mejoraPosicionActual = `(` + avanzaPosicionActual + ` OR ` + completaPosicionActual + `)`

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
//   - posicion_actual se escribe si no hay fila de la unidad o si located_at
//     avanza. Si la fila es esta misma muestra, solo se completan con COALESCE
//     viaje, cliente, dirección y gps_id vacíos: el duplicado puede traer otro
//     payload (la llave no lo incluye, DEC-170) y no pisa estado_vehiculo,
//     velocidad, rumbo, payload ni nada que la primera copia ya trae. Si la unidad tiene hoy otro vehículo vigente, la muestra no se
//     proyecta a ella.
//   - Además, la unidad que tiene el vehículo de la muestra AHORA recibe su
//     última muestra como posición actual aunque la serie no se la atribuya
//     (anterior al enlace, DEC-165 #4); ver reponerPosicionActual.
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
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
			ON CONFLICT (dedup_key) DO NOTHING`,
			p.Fuente, p.Objeto, p.VehicleID, p.GPSID, p.UnidadID, p.ViajeID, p.ClienteID,
			p.Lat, p.Lon, p.LocatedAt, p.ReceivedAt, p.Rumbo, p.Velocidad, p.EstadoVehiculo, p.Direccion, p.Payload, p.DedupKey)
		if err != nil {
			return fmt.Errorf("insertar posición: %w", err)
		}
		insertada = tag.RowsAffected() > 0
		ahora := a.reloj.Ahora()
		if p.UnidadID != nil {
			if err := a.proyectarDeLaUnidad(ctx, tx, p, insertada, ahora); err != nil {
				return err
			}
		}
		// La unidad que tiene este vehículo AHORA puede no ser la de la serie
		// (muestra anterior al enlace, o de una unidad anterior): su posición
		// actual es la última muestra del vehículo, no la atribución (DEC-165 #4).
		var vigente *string
		if err := tx.QueryRow(ctx, `SELECT procesamiento.unidad_en($1, $2, $3)`,
			p.Fuente, p.VehicleID, ahora).Scan(&vigente); err != nil {
			return fmt.Errorf("resolver unidad vigente del vehículo: %w", err)
		}
		if vigente != nil && (p.UnidadID == nil || *p.UnidadID != *vigente) {
			return reponerPosicionActual(ctx, tx, *vigente, ahora)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("procesamiento: registrar posición: %w", err)
	}
	return insertada, nil
}

// proyectarDeLaUnidad escribe posicion_actual de la unidad con la que se atribuyó
// la muestra (regla de DT-38, ver RegistrarPosicion). Si la unidad tiene hoy un
// vehículo vigente y no es el de la muestra, no la escribe: la muestra es de un
// vehículo que ya no es suyo y su posición actual la repone reponerPosicionActual.
func (a *Almacen) proyectarDeLaUnidad(ctx context.Context, tx pgx.Tx, p Posicion, insertada bool, ahora time.Time) error {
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
	var fuente, vehicleID string
	esVigente := false
	err := tx.QueryRow(ctx, vehiculoVigenteSQL, *p.UnidadID, ahora).Scan(&fuente, &vehicleID)
	switch {
	case err == nil:
		if fuente != p.Fuente || vehicleID != p.VehicleID {
			return nil
		}
		esVigente = true
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("resolver vehículo vigente de la unidad: %w", err)
	}
	// esVigente ($18) permite reemplazar la fila de OTRO vehículo aunque su
	// located_at sea mayor; sin vehículo vigente conocido rige solo located_at.
	_, err = tx.Exec(ctx, `
		INSERT INTO procesamiento.posicion_actual AS pa (`+columnasPosicion+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		ON CONFLICT (unidad_id) DO UPDATE SET `+actualizarPosicionActual+`
		WHERE ($18 AND (pa.fuente, pa.vehicle_id) IS DISTINCT FROM (EXCLUDED.fuente, EXCLUDED.vehicle_id))
		   OR `+avanzaPosicionActual,
		p.Fuente, p.Objeto, p.VehicleID, p.GPSID, p.UnidadID, p.ViajeID, p.ClienteID,
		p.Lat, p.Lon, p.LocatedAt, p.ReceivedAt, p.Rumbo, p.Velocidad, p.EstadoVehiculo, p.Direccion, p.Payload, p.DedupKey,
		esVigente)
	if err != nil {
		return fmt.Errorf("actualizar posición actual: %w", err)
	}
	if insertada {
		return nil
	}
	// Duplicado de la misma muestra: completa solo lo vacío (misma guarda de
	// viaje que completaPosicionActual); no toca estado, velocidad ni payload.
	_, err = tx.Exec(ctx, `
		UPDATE procesamiento.posicion_actual
		   SET viaje_id = COALESCE(viaje_id, $3), cliente_id = COALESCE(cliente_id, $4),
		       direccion = COALESCE(direccion, $5), gps_id = COALESCE(gps_id, $6)
		 WHERE unidad_id = $1 AND dedup_key = $2
		   AND (viaje_id IS NULL OR viaje_id = $3)`,
		p.UnidadID, p.DedupKey, p.ViajeID, p.ClienteID, p.Direccion, p.GPSID)
	if err != nil {
		return fmt.Errorf("completar posición actual: %w", err)
	}
	return nil
}

// Barrer completa unidad_id de las muestras sin unidad recibidas dentro de
// VentanaBarrido, con unidad_en. Cierra la carrera entre la ingesta y un evento de
// enlace o de unidad: Resolver corre fuera de la transacción del insert, así que
// una muestra resuelta antes de que el evento confirme y guardada después no la
// ve reatribuir. Idempotente y sin reescribir: solo toca unidad_id NULL.
// Devuelve cuántas completó. posicion_actual no se toca: se corrige cuando el
// polling repite o renueva la muestra (DT-38).
//
// Actualiza una sola tabla, sin unir posicion consigo misma. Con la autounión
// (UPDATE ... FROM posicion) y estadísticas viejas, PostgreSQL elegía un nested
// loop que llamaba a unidad_en por cada PAR de muestras sin unidad: con 7,091
// muestras corrió 31 min (DEC-176). Así el costo es lineal: una llamada por
// candidata (filtro) y otra por cada muestra completada (SET), que dan lo mismo
// porque unidad_en es STABLE.
func (a *Almacen) Barrer(ctx context.Context) (int64, error) {
	tag, err := a.pool.Exec(ctx, `
		UPDATE procesamiento.posicion
		   SET unidad_id = procesamiento.unidad_en(fuente, vehicle_id, located_at)
		 WHERE unidad_id IS NULL AND received_at > $1
		   AND procesamiento.unidad_en(fuente, vehicle_id, located_at) IS NOT NULL`,
		a.reloj.Ahora().Add(-VentanaBarrido))
	if err != nil {
		return 0, fmt.Errorf("procesamiento: barrer muestras sin unidad: %w", err)
	}
	return tag.RowsAffected(), nil
}

// PosicionVigente devuelve la posición actual de una unidad: la fila de
// posicion_actual solo si es del vehículo de Motive que la unidad tiene vigente
// AHORA (DEC-165 #4). Si la unidad no tiene vehículo vigente (enlace cerrado,
// unidad inactiva) o su vehículo cambió y aún no hay muestra del nuevo, la fila
// guardada es de un vehículo que ya no es suyo y no se devuelve (NoEncontrado).
// Se filtra al leer porque posicion_actual no admite DELETE.
func (a *Almacen) PosicionVigente(ctx context.Context, unidadID string) (Posicion, error) {
	var p Posicion
	err := a.pool.QueryRow(ctx, `
		SELECT `+columnasPosicion+`
		  FROM procesamiento.posicion_actual
		 WHERE unidad_id = $1
		   AND (fuente, vehicle_id) = (`+vehiculoVigenteSQL+`)`, unidadID, a.reloj.Ahora()).
		Scan(&p.Fuente, &p.Objeto, &p.VehicleID, &p.GPSID, &p.UnidadID, &p.ViajeID, &p.ClienteID,
			&p.Lat, &p.Lon, &p.LocatedAt, &p.ReceivedAt, &p.Rumbo, &p.Velocidad, &p.EstadoVehiculo,
			&p.Direccion, &p.Payload, &p.DedupKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return Posicion{}, platformerrors.NewNoEncontrado("procesamiento: sin posición vigente para unidad %s", unidadID)
	}
	if err != nil {
		return Posicion{}, fmt.Errorf("procesamiento: leer posición vigente de %s: %w", unidadID, err)
	}
	return p, nil
}

// TieneGPSEnlazado dice si la unidad tiene hoy un vehículo de Motive vigente
// (el mismo criterio que PosicionVigente), haya o no muestra todavía.
func (a *Almacen) TieneGPSEnlazado(ctx context.Context, unidadID string) (bool, error) {
	var ok bool
	if err := a.pool.QueryRow(ctx, `SELECT EXISTS (`+vehiculoVigenteSQL+`)`, unidadID, a.reloj.Ahora()).Scan(&ok); err != nil {
		return false, fmt.Errorf("procesamiento: consultar GPS enlazado de %s: %w", unidadID, err)
	}
	return ok, nil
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
		ON CONFLICT (unidad_id) DO UPDATE SET `+actualizarPosicionActual+`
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
