package procesamiento

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/estados"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-pkg-platform-go/inbox"
	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/jackc/pgx/v5"
)

// Consumidor es el nombre durable del módulo en el bus (DEC-057) y el valor
// que se registra en inbox_evento.
const Consumidor = "procesamiento"

// TiposViaje son los eventos viaje.* que alimentan unidad_viaje (E2 §3.2). No se
// consume viaje.cerrado: el cierre ya llega como viaje.estado_cambiado.
var TiposViaje = []string{
	"viaje.creado",
	"viaje.estado_cambiado",
	"viaje.asignado",
	"viaje.reasignado",
}

var (
	// ErrViajeDesconocido indica un evento de un viaje cuyo viaje.creado no se
	// proyectó. No se infiere el cliente (DEC-159 #6): el consumidor falla y el
	// bus reintenta y, agotados los reintentos, cuarentena.
	ErrViajeDesconocido = errors.New("procesamiento: evento de un viaje sin viaje.creado proyectado")
	// ErrEstadoFueraDeContrato marca un estado de viaje que este servicio aún no
	// conoce (el contrato se adelantó). NO es permanente: se reintenta y, agotados
	// los intentos, va a cuarentena para reproducirlo al actualizar el servicio.
	ErrEstadoFueraDeContrato = errors.New("procesamiento: estado de viaje fuera del contrato")
	// ErrPayloadInvalido marca un payload que no se puede decodificar o al que
	// le falta un campo obligatorio.
	ErrPayloadInvalido = errors.New("procesamiento: payload de viaje inválido")
	// ErrTipoNoSoportado marca un tipo de evento que esta proyección no consume.
	ErrTipoNoSoportado = errors.New("procesamiento: tipo de evento sin proyección")
)

// UnidadViaje es la fila de la proyección: el viaje, su cliente, su estado y la
// escolta vigente. Solo identificadores.
type UnidadViaje struct {
	ViajeID     string
	ClienteID   string
	Estado      string
	UnidadesIDs []string
	CreadoEn    time.Time
	EstadoEn    time.Time
	// EscoltaEn es nil mientras el viaje no tiene escolta.
	EscoltaEn *time.Time
	// AsignadaEn es la marca de asignación de cada unidad de la escolta.
	AsignadaEn map[string]time.Time
}

// Cambio es un evento viaje.* ya decodificado. Solo trae los campos del tipo
// que lo originó.
type Cambio struct {
	Tipo        string
	ViajeID     string
	ClienteID   string   // viaje.creado
	Estado      string   // viaje.creado, viaje.estado_cambiado (a_estado)
	UnidadesIDs []string // viaje.asignado, viaje.reasignado
	En          time.Time
}

// DecodificarCambio lee el payload tal como lo serializa operacion: un mapa
// armado a mano, no el proto generado. Por eso viaje.asignado trae
// `asignada_en` (el proto dice `asignado_en`) y viaje.estado_cambiado trae
// `a_estado`/`cambiado_en`. Los campos extra (p. ej. los de viaje.cerrado) se
// ignoran.
func DecodificarCambio(tipo string, payload []byte) (Cambio, error) {
	var p struct {
		ViajeID      string    `json:"viaje_id"`
		ClienteID    string    `json:"cliente_id"`
		Estado       string    `json:"estado"`
		AEstado      string    `json:"a_estado"`
		UnidadesIDs  []string  `json:"unidades_ids"`
		CreadoEn     time.Time `json:"creado_en"`
		CambiadoEn   time.Time `json:"cambiado_en"`
		AsignadaEn   time.Time `json:"asignada_en"`
		ReasignadoEn time.Time `json:"reasignado_en"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return Cambio{}, fmt.Errorf("%w: %s: %v", ErrPayloadInvalido, tipo, err)
	}
	c := Cambio{Tipo: tipo, ViajeID: p.ViajeID}
	switch tipo {
	case "viaje.creado":
		c.ClienteID, c.Estado, c.En = p.ClienteID, p.Estado, p.CreadoEn
	case "viaje.estado_cambiado":
		c.Estado, c.En = p.AEstado, p.CambiadoEn
	case "viaje.asignado":
		c.UnidadesIDs, c.En = p.UnidadesIDs, p.AsignadaEn
	case "viaje.reasignado":
		c.UnidadesIDs, c.En = p.UnidadesIDs, p.ReasignadoEn
	default:
		return Cambio{}, fmt.Errorf("%w: %s", ErrTipoNoSoportado, tipo)
	}
	if err := c.validar(); err != nil {
		return Cambio{}, err
	}
	return c, nil
}

func (c Cambio) validar() error {
	faltan := func(campo string) error {
		return fmt.Errorf("%w: %s sin %s", ErrPayloadInvalido, c.Tipo, campo)
	}
	switch {
	case c.ViajeID == "":
		return faltan("viaje_id")
	case c.En.IsZero():
		return faltan("marca de tiempo")
	case c.Tipo == "viaje.creado" && c.ClienteID == "":
		return faltan("cliente_id")
	}
	// El estado debe ser uno del contrato; no se guarda un token inventado. No es
	// payload inválido: puede ser deriva de versión, y debe quedar reproducible.
	if c.Tipo == "viaje.creado" || c.Tipo == "viaje.estado_cambiado" {
		if !slices.Contains(estados.EstadosViaje, estados.EstadoViaje(c.Estado)) {
			return fmt.Errorf("%w: %s con estado %q", ErrEstadoFueraDeContrato, c.Tipo, c.Estado)
		}
	}
	return nil
}

// AplicarCambio calcula la fila resultante. Es pura: no toca la base.
//
//   - viaje.creado siembra viaje→cliente; si la fila ya existe es no-op.
//   - viaje.asignado reemplaza la escolta completa y deja el estado ASIGNADO
//     (operacion no publica viaje.estado_cambiado en esa transición).
//   - viaje.reasignado reemplaza la escolta sin cambiar el estado.
//   - viaje.estado_cambiado actualiza el estado.
//
// Todo cambio que no sea creado exige la fila previa: sin ella devuelve
// ErrViajeDesconocido y nunca infiere el cliente.
func AplicarCambio(actual *UnidadViaje, c Cambio) (UnidadViaje, error) {
	if c.Tipo == "viaje.creado" {
		if actual != nil {
			return *actual, nil
		}
		return UnidadViaje{
			ViajeID: c.ViajeID, ClienteID: c.ClienteID, Estado: c.Estado,
			UnidadesIDs: []string{}, CreadoEn: c.En, EstadoEn: c.En,
			AsignadaEn: map[string]time.Time{},
		}, nil
	}
	if actual == nil {
		return UnidadViaje{}, fmt.Errorf("%w: %s de %s", ErrViajeDesconocido, c.Tipo, c.ViajeID)
	}
	nueva := *actual
	switch c.Tipo {
	case "viaje.estado_cambiado":
		nueva.Estado, nueva.EstadoEn = c.Estado, c.En
	case "viaje.asignado":
		nueva.Estado, nueva.EstadoEn = string(estados.EstadoAsignado), c.En
		nueva.UnidadesIDs, nueva.EscoltaEn = escolta(c.UnidadesIDs), &c.En
		nueva.AsignadaEn = marcas(c.UnidadesIDs, nil, c.En)
	case "viaje.reasignado":
		nueva.UnidadesIDs, nueva.EscoltaEn = escolta(c.UnidadesIDs), &c.En
		nueva.AsignadaEn = marcas(c.UnidadesIDs, actual.AsignadaEn, c.En)
	default:
		return UnidadViaje{}, fmt.Errorf("%w: %s", ErrTipoNoSoportado, c.Tipo)
	}
	return nueva, nil
}

// escolta copia la lista y evita nil, que pgx escribiría como NULL.
func escolta(ids []string) []string { return append([]string{}, ids...) }

// marcas arma la marca de asignación de cada unidad: conserva la previa de las
// que permanecen y usa en para las nuevas. Las que salen se descartan.
func marcas(ids []string, previas map[string]time.Time, en time.Time) map[string]time.Time {
	m := make(map[string]time.Time, len(ids))
	for _, id := range ids {
		if t, ok := previas[id]; ok {
			m[id] = t
		} else {
			m[id] = en
		}
	}
	return m
}

// estadosEnCurso son los estados en los que el viaje ya se mueve y por tanto
// atribuye posiciones (DEC-159). Se toman del contrato, no se copian.
var estadosEnCurso = []string{
	string(estados.EstadoEnEmbarque),
	string(estados.EstadoEnTransito),
	string(estados.EstadoEnDestino),
	string(estados.EstadoEnDescarga),
}

// estadosEnCursoSQL es estadosEnCurso como lista literal de SQL, para las
// consultas que deben usar el índice parcial unidad_viaje_en_curso_idx
// (0003_unidad_viaje.sql). Con los estados como parámetro, PostgreSQL solo usa el
// índice cuando replanea cada llamada con el valor concreto; el plan genérico de
// la sentencia preparada no puede probar que la consulta cae dentro del
// predicado y recorre toda la proyección, que conserva los viajes terminados.
// Los valores vienen del contrato, no de una entrada externa.
var estadosEnCursoSQL = listaSQL(estadosEnCurso)

func listaSQL(valores []string) string {
	citados := make([]string, len(valores))
	for i, v := range valores {
		citados[i] = "'" + strings.ReplaceAll(v, "'", "''") + "'"
	}
	return strings.Join(citados, ", ")
}

// ProyeccionAsignacion mantiene unidad_viaje con el pool del rol
// op_procesamiento y responde qué viaje tiene una unidad.
type ProyeccionAsignacion struct {
	pool *pgxpool.Pool
	// version es la versión de datos que invalida la caché del mapa (DEC-176 #1).
	version *atomic.Uint64
}

// NuevaProyeccionAsignacion construye la proyección sobre el pool del módulo.
// version es la versión de datos del proceso (obligatoria): sube con cada
// evento aplicado.
func NuevaProyeccionAsignacion(pool *pgxpool.Pool, version *atomic.Uint64) *ProyeccionAsignacion {
	return &ProyeccionAsignacion{pool: pool, version: version}
}

// Procesar es el bus.Handler de los viaje.* (los suscribe Suscribir): aplica el sobre y devuelve el error tal cual para
// que el bus reintente y, agotados los reintentos, cuarentene.
func (p *ProyeccionAsignacion) Procesar(ctx context.Context, s bus.Sobre) error {
	return p.Aplicar(ctx, s.EventoID, s.Tipo, s.Payload)
}

// Aplicar registra el evento_id en el inbox y aplica el cambio en UNA
// transacción. Un duplicado es no-op. Si el cambio falla (p. ej.
// ErrViajeDesconocido), el alta del inbox se revierte y el reintento vuelve a
// intentarlo.
func (p *ProyeccionAsignacion) Aplicar(ctx context.Context, eventoID, tipo string, payload []byte) error {
	c, err := DecodificarCambio(tipo, payload)
	if err != nil {
		return err
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("procesamiento: abrir tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// platform-go/inbox escribe en `inbox_evento` sin calificar: se fija el
	// esquema solo dentro de esta tx para no depender del search_path del pool.
	if _, err := tx.Exec(ctx, `SELECT set_config('search_path', $1, true)`, "procesamiento"); err != nil {
		return fmt.Errorf("procesamiento: fijar search_path: %w", err)
	}
	if err := inbox.Registrar(ctx, tx, eventoID, tipo, Consumidor); err != nil {
		if errors.Is(err, inbox.ErrYaProcesado) {
			// Duplicado: la tx revierte sin efecto, pero la versión sube igual. Si un
			// commit anterior se aplicó y su respuesta se perdió, esta reentrega es el
			// único aviso a la caché del mapa (DEC-176 #1); solo cuesta releer una vez.
			// Es lo mismo que hace ProyeccionEnlace.enTx.
			p.version.Add(1)
			return nil
		}
		return fmt.Errorf("procesamiento: registrar inbox: %w", err)
	}

	actual, err := leerParaActualizar(ctx, tx, c.ViajeID)
	if err != nil {
		return err
	}
	nueva, err := AplicarCambio(actual, c)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO procesamiento.unidad_viaje
		  (viaje_id, cliente_id, estado, unidades_ids, creado_en, estado_en, escolta_en, asignada_en)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (viaje_id) DO UPDATE SET
		  estado = EXCLUDED.estado,
		  unidades_ids = EXCLUDED.unidades_ids,
		  estado_en = EXCLUDED.estado_en,
		  escolta_en = EXCLUDED.escolta_en,
		  asignada_en = EXCLUDED.asignada_en`,
		nueva.ViajeID, nueva.ClienteID, nueva.Estado, nueva.UnidadesIDs,
		nueva.CreadoEn, nueva.EstadoEn, nueva.EscoltaEn, nueva.AsignadaEn); err != nil {
		return fmt.Errorf("procesamiento: guardar unidad_viaje %s: %w", c.ViajeID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("procesamiento: commit: %w", err)
	}
	p.version.Add(1) // después del commit: quien lea con la versión nueva ve el cambio
	return nil
}

const columnasUnidadViaje = `viaje_id, cliente_id, estado, unidades_ids, creado_en, estado_en, escolta_en, asignada_en`

func escanear(r pgx.Row) (UnidadViaje, error) {
	var u UnidadViaje
	err := r.Scan(&u.ViajeID, &u.ClienteID, &u.Estado, &u.UnidadesIDs, &u.CreadoEn, &u.EstadoEn, &u.EscoltaEn, &u.AsignadaEn)
	return u, err
}

func leerParaActualizar(ctx context.Context, tx pgx.Tx, viajeID string) (*UnidadViaje, error) {
	u, err := escanear(tx.QueryRow(ctx,
		`SELECT `+columnasUnidadViaje+` FROM procesamiento.unidad_viaje WHERE viaje_id = $1 FOR UPDATE`, viajeID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("procesamiento: leer unidad_viaje %s: %w", viajeID, err)
	}
	return &u, nil
}

// ViajeEnCurso resuelve el viaje de una unidad para atribuir una posición
// (DEC-159 #6): el cliente sale del viaje, nunca del roster de la unidad.
//
// Solo cuenta un viaje cuya escolta vigente incluye la unidad y cuyo estado está
// en curso (EN_EMBARQUE, EN_TRANSITO, EN_DESTINO o EN_DESCARGA). Una unidad
// puede tener varios viajes no terminales a la vez (la reserva de operacion
// solo bloquea una ventana de 3 horas), pero ASIGNADO y APTO_PARA_SALIDA no
// cuentan. Si hubiera más de uno en curso, devuelve el que se asignó primero a
// esa unidad. Sin ninguno devuelve ok=false y error nil: es el caso normal de
// una posición de unidad sin viaje y sin cliente, no una falla.
func (p *ProyeccionAsignacion) ViajeEnCurso(ctx context.Context, unidadID string) (v UnidadViaje, ok bool, err error) {
	v, err = escanear(p.pool.QueryRow(ctx,
		`SELECT `+columnasUnidadViaje+` FROM procesamiento.unidad_viaje
		  WHERE $1 = ANY(unidades_ids) AND estado IN (`+estadosEnCursoSQL+`)
		  ORDER BY (asignada_en->>$1)::timestamptz NULLS LAST, viaje_id
		  LIMIT 1`,
		unidadID))
	if errors.Is(err, pgx.ErrNoRows) {
		return UnidadViaje{}, false, nil
	}
	if err != nil {
		return UnidadViaje{}, false, fmt.Errorf("procesamiento: consultar viaje en curso de la unidad %s: %w", unidadID, err)
	}
	return v, true, nil
}

// Viaje devuelve la fila de la proyección de un viaje. Si el viaje no se
// proyectó devuelve NoEncontrado: es la base del 404 de la lectura de posiciones.
func (p *ProyeccionAsignacion) Viaje(ctx context.Context, viajeID string) (UnidadViaje, error) {
	v, err := escanear(p.pool.QueryRow(ctx,
		`SELECT `+columnasUnidadViaje+` FROM procesamiento.unidad_viaje WHERE viaje_id = $1`, viajeID))
	if errors.Is(err, pgx.ErrNoRows) {
		return UnidadViaje{}, platformerrors.NewNoEncontrado("procesamiento: viaje no proyectado")
	}
	if err != nil {
		return UnidadViaje{}, fmt.Errorf("procesamiento: consultar viaje: %w", err)
	}
	return v, nil
}

// ViajesEnCurso devuelve hasta limite viajes en curso con viaje_id mayor que
// despues (vacío = desde el principio), en orden ascendente (DEC-179). Con todos
// ignora clientes; sin todos y sin clientes no hay alcance y devuelve vacío sin
// consultar. Sin COLLATE: para UUID canónicos en minúsculas (los únicos que la
// lectura sirve) toda colación da el mismo orden que el binario, y así la
// consulta usa el índice parcial ya ordenado.
func (p *ProyeccionAsignacion) ViajesEnCurso(ctx context.Context, todos bool, clientes []string, despues string, limite int) ([]UnidadViaje, error) {
	if !todos && len(clientes) == 0 {
		return nil, nil
	}
	rows, err := p.pool.Query(ctx,
		`SELECT `+columnasUnidadViaje+` FROM procesamiento.unidad_viaje
		  WHERE estado IN (`+estadosEnCursoSQL+`)
		    AND ($1::bool OR cliente_id = ANY($2::text[]))
		    AND ($3::text = '' OR viaje_id > $3::text)
		  ORDER BY viaje_id
		  LIMIT $4`,
		todos, clientes, despues, limite)
	if err != nil {
		return nil, fmt.Errorf("procesamiento: consultar viajes en curso: %w", err)
	}
	defer rows.Close()
	var vs []UnidadViaje
	for rows.Next() {
		v, err := escanear(rows)
		if err != nil {
			return nil, fmt.Errorf("procesamiento: leer viaje en curso: %w", err)
		}
		vs = append(vs, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("procesamiento: recorrer viajes en curso: %w", err)
	}
	return vs, nil
}

// estadosTerminales son los estados sin salida del contrato: el viaje ya no
// ocupa a la unidad, y su estado_en es el instante en que terminó.
var estadosTerminales = func() []string {
	var ts []string
	for _, e := range estados.EstadosViaje {
		if e.EsTerminal() {
			ts = append(ts, string(e))
		}
	}
	return ts
}()
