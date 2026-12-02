package procesamiento

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/estados"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/inbox"
	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-pkg-platform-go/worker"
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
	// ErrPayloadInvalido marca un payload que no se puede decodificar o al que
	// le falta un campo obligatorio.
	ErrPayloadInvalido = errors.New("procesamiento: payload de viaje inválido")
	// ErrTipoNoSoportado marca un tipo de evento que esta proyección no consume.
	ErrTipoNoSoportado = errors.New("procesamiento: tipo de evento sin proyección")
	// ErrSinViajeVigente indica que la unidad no está en la escolta de ningún
	// viaje no terminal.
	ErrSinViajeVigente = errors.New("procesamiento: la unidad no tiene viaje vigente")
	// ErrViajeVigenteAmbiguo indica más de un viaje no terminal con la misma
	// unidad. La reserva de operacion lo impide; si ocurre, no se adivina.
	ErrViajeVigenteAmbiguo = errors.New("procesamiento: la unidad aparece en más de un viaje vigente")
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
	// El estado debe ser uno del contrato; no se guarda un token inventado.
	if c.Tipo == "viaje.creado" || c.Tipo == "viaje.estado_cambiado" {
		if !slices.Contains(estados.EstadosViaje, estados.EstadoViaje(c.Estado)) {
			return fmt.Errorf("%w: %s con estado %q fuera del contrato", ErrPayloadInvalido, c.Tipo, c.Estado)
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
	case "viaje.reasignado":
		nueva.UnidadesIDs, nueva.EscoltaEn = escolta(c.UnidadesIDs), &c.En
	default:
		return UnidadViaje{}, fmt.Errorf("%w: %s", ErrTipoNoSoportado, c.Tipo)
	}
	return nueva, nil
}

// escolta copia la lista y evita nil, que pgx escribiría como NULL.
func escolta(ids []string) []string { return append([]string{}, ids...) }

// estadosTerminales se deriva del contrato (EstadoViaje.EsTerminal), no se copia.
var estadosTerminales = func() []string {
	var t []string
	for _, e := range estados.EstadosViaje {
		if e.EsTerminal() {
			t = append(t, string(e))
		}
	}
	return t
}()

// ProyeccionAsignacion mantiene unidad_viaje con el pool del rol
// op_procesamiento y responde qué viaje tiene una unidad.
type ProyeccionAsignacion struct {
	pool *pgxpool.Pool
}

// NuevaProyeccionAsignacion construye la proyección sobre el pool del módulo.
func NuevaProyeccionAsignacion(pool *pgxpool.Pool) *ProyeccionAsignacion {
	return &ProyeccionAsignacion{pool: pool}
}

// Suscribir crea el consumidor durable `procesamiento` sobre los viaje.* de
// TiposViaje, igual que reportes. La raíz arranca el worker devuelto.
func (p *ProyeccionAsignacion) Suscribir(sub bus.Subscriber) (worker.Worker, error) {
	return sub.Subscribe(Consumidor, bus.SensibilidadAmplia, TiposViaje, p.Procesar)
}

// Procesar es el bus.Handler: aplica el sobre y devuelve el error tal cual para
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
			return nil // duplicado: la tx revierte sin efecto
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
		  (viaje_id, cliente_id, estado, unidades_ids, creado_en, estado_en, escolta_en)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (viaje_id) DO UPDATE SET
		  estado = EXCLUDED.estado,
		  unidades_ids = EXCLUDED.unidades_ids,
		  estado_en = EXCLUDED.estado_en,
		  escolta_en = EXCLUDED.escolta_en`,
		nueva.ViajeID, nueva.ClienteID, nueva.Estado, nueva.UnidadesIDs,
		nueva.CreadoEn, nueva.EstadoEn, nueva.EscoltaEn); err != nil {
		return fmt.Errorf("procesamiento: guardar unidad_viaje %s: %w", c.ViajeID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("procesamiento: commit: %w", err)
	}
	return nil
}

const columnasUnidadViaje = `viaje_id, cliente_id, estado, unidades_ids, creado_en, estado_en, escolta_en`

func escanear(r pgx.Row) (UnidadViaje, error) {
	var u UnidadViaje
	err := r.Scan(&u.ViajeID, &u.ClienteID, &u.Estado, &u.UnidadesIDs, &u.CreadoEn, &u.EstadoEn, &u.EscoltaEn)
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

// ViajeVigente devuelve el viaje no terminal cuya escolta incluye la unidad, con
// su cliente. Lo usará la atribución de posiciones: el cliente sale del viaje,
// nunca del roster de la unidad (DEC-159 #6). Devuelve ErrSinViajeVigente si no
// hay viaje y ErrViajeVigenteAmbiguo si hay más de uno.
func (p *ProyeccionAsignacion) ViajeVigente(ctx context.Context, unidadID string) (UnidadViaje, error) {
	filas, err := p.pool.Query(ctx,
		`SELECT `+columnasUnidadViaje+` FROM procesamiento.unidad_viaje
		  WHERE $1 = ANY(unidades_ids) AND NOT (estado = ANY($2)) LIMIT 2`,
		unidadID, estadosTerminales)
	if err != nil {
		return UnidadViaje{}, fmt.Errorf("procesamiento: consultar viaje de la unidad %s: %w", unidadID, err)
	}
	defer filas.Close()
	var vigentes []UnidadViaje
	for filas.Next() {
		u, err := escanear(filas)
		if err != nil {
			return UnidadViaje{}, fmt.Errorf("procesamiento: leer viaje de la unidad %s: %w", unidadID, err)
		}
		vigentes = append(vigentes, u)
	}
	if err := filas.Err(); err != nil {
		return UnidadViaje{}, fmt.Errorf("procesamiento: consultar viaje de la unidad %s: %w", unidadID, err)
	}
	switch len(vigentes) {
	case 0:
		return UnidadViaje{}, ErrSinViajeVigente
	case 1:
		return vigentes[0], nil
	}
	return UnidadViaje{}, ErrViajeVigenteAmbiguo
}
