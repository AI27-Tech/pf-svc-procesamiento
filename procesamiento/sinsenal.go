package procesamiento

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/registro"
	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-pkg-platform-go/outbox"
	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Alerta de pérdida de señal (E2-T14, DEC-166, contratos tracer.55).
//
// La detección es por VIAJE: una sola condición aunque tenga dos unidades. El
// estado se persiste en sin_senal_viaje en la misma transacción que escribe el
// evento en el outbox, y se reconcilia en cada pasada (la primera es la que sigue al primer sondeo exitoso).

// La edad de una muestra se mide contra el instante del ÚLTIMO SONDEO EXITOSO de
// Motive, no contra el reloj del detector (DEC-170, medición de 15 s): así la fase
// del polling (hasta un ciclo) no cuenta como antigüedad. Un sondeo fallido no
// avanza ese instante: con Motive caído la edad deja de crecer y no se abren
// condiciones nuevas (supresión de DEC-170 #3, por construcción; el aviso del
// canal caído está en canal.go, E2-T15). Tras arrancar no se evalúa nada hasta el primer sondeo exitoso.

// Tipos de los eventos que publica el detector.
const (
	TipoSinSenalDetectado  = "sin_senal.detectado"
	TipoSinSenalRecuperado = "sin_senal.recuperado"
)

// IntervaloDetectorPorDefecto es cada cuánto se evalúan los viajes en curso.
const IntervaloDetectorPorDefecto = 5 * time.Second

// AntiguedadMaximaAlEntrar es cuánta antigüedad, medida contra la entrada de la
// unidad al viaje, puede tener su última muestra en marcha para que cuente. Una
// muestra más vieja (dispositivo desconectado) deja a la unidad sin datos y no
// abre SIN_SENAL (DEC-166, DT-41). Se mide contra la entrada, no contra la hora
// actual: una pérdida real durante el viaje sigue alertando aunque dure horas.
//
// shortcut: constante fija de 1 hora, sin parámetro en Catálogos; subirla a
// parámetro editable si operación necesita ajustarla sin desplegar.
const AntiguedadMaximaAlEntrar = time.Hour

// SondeoExitoso guarda el instante del último sondeo exitoso de Motive. Lo marca
// el polling y lo lee el detector; vive en memoria, sin tabla: tras un reinicio
// está vacío y el detector no evalúa hasta el primer sondeo exitoso.
//
// También recuerda si la ÚLTIMA consulta a Motive falló (E2-T15, DEC-170 #18):
// es lo único que declara el canal caído. Un fallo local al registrar no cuenta.
type SondeoExitoso struct {
	ns      atomic.Int64
	fallido atomic.Bool
	ciclo   atomic.Bool // hubo al menos una consulta a Motive (buena o fallida)
}

// Marcar registra t como el instante del último sondeo exitoso.
func (s *SondeoExitoso) Marcar(t time.Time) { s.ns.Store(t.UnixNano()) }

// FijarFallo registra si la última consulta a Motive falló (error HTTP o
// paginación incompleta). Una consulta buena lo limpia aunque luego falle un registro.
func (s *SondeoExitoso) FijarFallo(f bool) {
	s.fallido.Store(f)
	s.ciclo.Store(true)
}

// Consultado dice si ya hubo una consulta a Motive. Sin polling (sin MOTIVE_API_KEY)
// o antes del primer ciclo es false: no hay evidencia del canal.
func (s *SondeoExitoso) Consultado() bool { return s.ciclo.Load() }

// Fallido dice si la última consulta a Motive falló. Sin ciclos aún es false.
func (s *SondeoExitoso) Fallido() bool { return s.fallido.Load() }

// Ultimo devuelve el instante del último sondeo exitoso; ok=false si no hubo.
func (s *SondeoExitoso) Ultimo() (time.Time, bool) {
	ns := s.ns.Load()
	return time.Unix(0, ns).UTC(), ns != 0
}

// FuenteSondeo es lo que el detector necesita saber del polling. *SondeoExitoso la cumple.
type FuenteSondeo interface {
	Ultimo() (time.Time, bool)
}

// espacioEventos fija los evento_id: el mismo (viaje, tipo, instante) da siempre
// el mismo UUID, así una repetición choca con UNIQUE(evento_id) y no duplica.
var espacioEventos = uuid.MustParse("6f1c2b0e-6a53-4d0c-9d3e-2a0f6b7d9c11")

// claseMovimiento es la clasificación de DEC-165 #2 sin mirar la antigüedad.
type claseMovimiento int

const (
	claseOmitida claseMovimiento = iota // velocidad desconocida y sin `moving`: nunca alerta
	claseEnMarcha
	claseDetenido
	claseEstacionado
)

// Muestra es lo que la detección necesita de la última posición de una unidad.
type Muestra struct {
	LocatedAt time.Time
	Velocidad *float64
	Estado    *string
}

// clasificar aplica EXACTAMENTE las reglas de DEC-165 #2: en marcha = `moving` o
// velocidad > 0; con velocidad 0 (exacta, nil no es 0), `off` es estacionado y
// cualquier otro estado es detenido.
func (m Muestra) clasificar() claseMovimiento {
	moving := m.Estado != nil && *m.Estado == "moving"
	switch {
	case moving || (m.Velocidad != nil && *m.Velocidad > 0):
		return claseEnMarcha
	case m.Velocidad != nil && *m.Velocidad == 0:
		if m.Estado != nil && *m.Estado == "off" {
			return claseEstacionado
		}
		return claseDetenido
	}
	return claseOmitida
}

// vencimiento es el instante desde el cual la unidad cuenta como sin señal
// (estricto: cuenta cuando la antigüedad es MAYOR que el plazo). ok=false si esta
// muestra nunca alerta.
func (m Muestra) vencimiento(pl Plazos) (time.Time, bool) {
	switch m.clasificar() {
	case claseEnMarcha:
		return m.LocatedAt.Add(pl.Alerta), true
	case claseDetenido:
		return m.LocatedAt.Add(pl.Frescura), true
	}
	return time.Time{}, false
}

// UnidadEscolta es una unidad de la escolta tal como la ve la detección.
type UnidadEscolta struct {
	ID string
	// Muestra es nil si la unidad no cuenta (atiende otro viaje, no tiene
	// vehículo vigente o nunca reportó).
	Muestra *Muestra
	// Entrada es cuándo entró la unidad al viaje (asignada_en).
	Entrada time.Time
}

// sinSenal devuelve las unidades sin señal en ahora (ordenadas; el detector pasa
// el instante del último sondeo exitoso, no su reloj) y el primer
// instante en que alguna lo estuvo: por unidad max(vencimiento, entrada), y de
// todas, el menor.
func sinSenal(ahora time.Time, pl Plazos, unidades []UnidadEscolta) (ids []string, desde time.Time) {
	for _, u := range unidades {
		if u.Muestra == nil {
			continue
		}
		venc, ok := u.Muestra.vencimiento(pl)
		if !ok || !ahora.After(venc) {
			continue
		}
		// Solo aplica a la muestra en marcha, que es la del dispositivo desconectado (DT-41).
		if u.Muestra.clasificar() == claseEnMarcha && u.Entrada.Sub(u.Muestra.LocatedAt) > AntiguedadMaximaAlEntrar {
			continue
		}
		ids = append(ids, u.ID)
		if c := maxTiempo(venc, u.Entrada); desde.IsZero() || c.Before(desde) {
			desde = c
		}
	}
	slices.Sort(ids)
	return ids, desde
}

func maxTiempo(ts ...time.Time) time.Time {
	var m time.Time
	for _, t := range ts {
		if t.After(m) {
			m = t
		}
	}
	return m
}

// EstadoSinSenal es la fila de sin_senal_viaje.
type EstadoSinSenal struct {
	Tipo               string // TipoSinSenalDetectado o TipoSinSenalRecuperado
	Instante           time.Time
	UnidadesIDs        []string
	UltimoRecuperadoEn *time.Time
	UnidadesSinSenal   []string
}

// EventoSinSenal es lo que se publica por el outbox.
type EventoSinSenal struct {
	Tipo        string
	Instante    time.Time
	UnidadesIDs []string
}

// decidirDetectado resuelve la rama «hay unidades sin señal». Devuelve el evento
// si el viaje pasa de ninguna a alguna y el estado nuevo; con la condición ya
// abierta solo actualiza el conjunto de unidades, sin evento.
func decidirDetectado(prev *EstadoSinSenal, sin []string, desde time.Time) (nuevo EstadoSinSenal, ev *EventoSinSenal, cambia bool) {
	if prev != nil && prev.Tipo == TipoSinSenalDetectado {
		if slices.Equal(prev.UnidadesSinSenal, sin) {
			return *prev, nil, false
		}
		n := *prev
		n.UnidadesSinSenal = sin
		return n, nil, true
	}
	instante := desde
	var recuperado *time.Time
	if prev != nil {
		recuperado = prev.UltimoRecuperadoEn
		if recuperado != nil {
			instante = maxTiempo(instante, recuperado.Add(time.Microsecond))
		}
	}
	instante = instante.Truncate(time.Microsecond)
	return EstadoSinSenal{
		Tipo: TipoSinSenalDetectado, Instante: instante, UnidadesIDs: sin,
		UltimoRecuperadoEn: recuperado, UnidadesSinSenal: sin,
	}, &EventoSinSenal{Tipo: TipoSinSenalDetectado, Instante: instante, UnidadesIDs: sin}, true
}

// decidirRecuperado resuelve la rama «ninguna unidad sin señal» con la condición
// abierta: publica recuperado en max(causa, detectado_en) con las unidades que
// seguían sin señal en la evaluación anterior.
func decidirRecuperado(prev EstadoSinSenal, causa time.Time) (EstadoSinSenal, EventoSinSenal) {
	instante := maxTiempo(causa, prev.Instante).Truncate(time.Microsecond)
	unidades := prev.UnidadesSinSenal
	if len(unidades) == 0 {
		unidades = prev.UnidadesIDs
	}
	return EstadoSinSenal{
			Tipo: TipoSinSenalRecuperado, Instante: instante, UnidadesIDs: unidades,
			UltimoRecuperadoEn: &instante, UnidadesSinSenal: []string{},
		},
		EventoSinSenal{Tipo: TipoSinSenalRecuperado, Instante: instante, UnidadesIDs: unidades}
}

// Los puertos los declara el consumidor; ProyeccionAsignacion y Almacen los cumplen.
type (
	viajesDetector interface {
		ViajeEnCurso(ctx context.Context, unidadID string) (UnidadViaje, bool, error)
	}
	posicionesDetector interface {
		PosicionVigente(ctx context.Context, unidadID string) (Posicion, error)
	}
)

// Detector es el worker que evalúa los viajes en curso. Cumple worker.Worker.
type Detector struct {
	pool       *pgxpool.Pool
	viajes     viajesDetector
	posiciones posicionesDetector
	reloj      Reloj
	sondeo     FuenteSondeo
	log        *slog.Logger
	intervalo  time.Duration
	publicador *outbox.Publisher

	// Esperar bloquea hasta que pase d o se cancele ctx. nil usa un temporizador real.
	Esperar func(ctx context.Context, d time.Duration) error

	// Canal, si no es nil, suprime la apertura de condiciones nuevas mientras el
	// canal de entrada esté caído (E2-T15, DEC-170 #3). nil: sin supresión.
	Canal FuenteCanal

	corriendo atomic.Bool
	actividad atomic.Int64 // UnixNano de la última pasada

	// Vigilancia del sondeo (solo la toca Evaluar, que corre en un goroutine).
	visto   time.Time // último instante de sondeo visto
	desde   time.Time // reloj cuando visto cambió por última vez (o en la 1.ª pasada)
	avisado time.Time // reloj del último aviso; cero si no se avisó desde el último avance
}

// Cuánto sin avanzar el instante del sondeo antes del primer aviso (más de dos
// ciclos de polling a 30 s) y cada cuánto se repite.
const (
	avisoSondeoSinAvance = 2 * time.Minute
	avisoSondeoCadencia  = 5 * time.Minute
)

// canalCaido consulta el canal una vez por pasada. Hoy Canal.Estado no falla; el
// puerto admite una fuente que sí, y entonces avisa y usa el estado que esa
// fuente devuelva junto al error (el valor cero es «normal»).
func (d *Detector) canalCaido(ctx context.Context) bool {
	if d.Canal == nil {
		return false
	}
	e, err := d.Canal.Estado(ctx)
	if err != nil && ctx.Err() == nil {
		d.log.Warn("detector de sin señal: no se pudo evaluar el canal; se usa el estado que devolvió la fuente", slog.Any("error", err))
	}
	return e.Caido
}

// Sondeo devuelve la fuente del instante contra el que el detector mide la edad.
func (d *Detector) Sondeo() FuenteSondeo { return d.sondeo }

// vigilarSondeo avisa (Warn limitado) cuando el instante del sondeo no avanza:
// el detector queda ciego y hasta E2-T15 no hay otro aviso. No cambia ninguna decisión.
func (d *Detector) vigilarSondeo(ultimo time.Time, ok bool) {
	reloj := d.reloj.Ahora()
	if d.desde.IsZero() || (ok && !ultimo.Equal(d.visto)) {
		d.desde, d.visto, d.avisado = reloj, ultimo, time.Time{}
		return
	}
	if reloj.Sub(d.desde) < avisoSondeoSinAvance || (!d.avisado.IsZero() && reloj.Sub(d.avisado) < avisoSondeoCadencia) {
		return
	}
	d.avisado = reloj
	d.log.Warn("detector de sin señal: el instante del sondeo no avanza; la edad de las muestras deja de crecer y no se abren alertas nuevas por tiempo",
		slog.Duration("sin_avance", reloj.Sub(d.desde)), slog.Bool("hubo_sondeo_desde_el_arranque", ok))
}

// NuevoDetector arma el detector. Un intervalo <= 0 usa IntervaloDetectorPorDefecto.
func NuevoDetector(pool *pgxpool.Pool, v *ProyeccionAsignacion, a *Almacen, reloj Reloj, sondeo FuenteSondeo, intervalo time.Duration, log *slog.Logger) (*Detector, error) {
	if pool == nil || v == nil || a == nil || reloj == nil || sondeo == nil {
		return nil, errors.New("procesamiento: el detector requiere pool, proyección, almacén, reloj y fuente de sondeo")
	}
	if intervalo <= 0 {
		intervalo = IntervaloDetectorPorDefecto
	}
	if intervalo < intervaloMinimo {
		return nil, fmt.Errorf("procesamiento: intervalo del detector %s menor al mínimo %s", intervalo, intervaloMinimo)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Detector{pool: pool, viajes: v, posiciones: a, reloj: reloj, sondeo: sondeo, log: log, intervalo: intervalo, publicador: outbox.NewPublisher()}, nil
}

// Name implementa worker.Worker.
func (d *Detector) Name() string { return "sin-senal-detector" }

// Ready implementa worker.Worker: sano si corre y sigue dando pasadas.
func (d *Detector) Ready(_ context.Context) error {
	if !d.corriendo.Load() {
		return errors.New("detector no iniciado")
	}
	if d.reloj.Ahora().Sub(time.Unix(0, d.actividad.Load())) > 3*d.intervalo+holguraReady {
		return errors.New("detector sin pasadas recientes")
	}
	return nil
}

// Run implementa worker.Worker: una pasada inmediata (reconciliación del estado
// persistido con el real) y luego una por intervalo, hasta cancelar ctx.
func (d *Detector) Run(ctx context.Context) error {
	d.corriendo.Store(true)
	defer d.corriendo.Store(false)
	esperar := d.Esperar
	if esperar == nil {
		esperar = esperarReal
	}
	for {
		if err := d.Evaluar(ctx); err != nil && ctx.Err() == nil {
			d.log.Warn("detector de sin señal: la pasada falló", slog.Any("error", err))
		}
		d.actividad.Store(d.reloj.Ahora().UnixNano())
		if err := esperar(ctx, d.intervalo); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// Evaluar hace una pasada sobre los viajes en curso y sobre los que tienen
// estado persistido (para descartar el de los terminales). Un viaje que falla no
// frena a los demás; se devuelve el primer error. Sin sondeo exitoso desde el
// arranque no hace nada (ni abre, ni cierra, ni descarta).
func (d *Detector) Evaluar(ctx context.Context) error {
	ahora, ok := d.sondeo.Ultimo()
	d.vigilarSondeo(ahora, ok)
	caido := d.canalCaido(ctx)
	if !ok {
		return nil
	}
	filas, err := d.pool.Query(ctx, `
		SELECT viaje_id FROM procesamiento.unidad_viaje WHERE estado IN (`+estadosEnCursoSQL+`)
		UNION SELECT viaje_id FROM procesamiento.sin_senal_viaje`)
	if err != nil {
		return fmt.Errorf("procesamiento: listar viajes a evaluar: %w", err)
	}
	ids, err := pgx.CollectRows(filas, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("procesamiento: listar viajes a evaluar: %w", err)
	}
	var primero error
	for _, id := range ids {
		if err := d.evaluarViaje(ctx, id, ahora, caido); err != nil && primero == nil {
			primero = err
		}
	}
	return primero
}

const columnasSinSenal = `tipo, instante, unidades_ids, ultimo_recuperado_en, unidades_sin_senal`

// evaluarViaje corre en UNA transacción que bloquea la fila del viaje: dos
// instancias no evalúan el mismo viaje a la vez, y el estado y el outbox se
// escriben juntos.
func (d *Detector) evaluarViaje(ctx context.Context, viajeID string, ahora time.Time, canalCaido bool) error {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("procesamiento: abrir tx: %w", err)
	}
	defer tx.Rollback(ctx)
	// El publicador de platform-go inserta en `outbox` sin calificar.
	if _, err := tx.Exec(ctx, `SELECT set_config('search_path', $1, true)`, "procesamiento"); err != nil {
		return fmt.Errorf("procesamiento: fijar search_path: %w", err)
	}

	v, err := leerParaActualizar(ctx, tx, viajeID)
	if err != nil {
		return err
	}
	var prev *EstadoSinSenal
	var e EstadoSinSenal
	err = tx.QueryRow(ctx, `SELECT `+columnasSinSenal+` FROM procesamiento.sin_senal_viaje WHERE viaje_id = $1`, viajeID).
		Scan(&e.Tipo, &e.Instante, &e.UnidadesIDs, &e.UltimoRecuperadoEn, &e.UnidadesSinSenal)
	switch {
	case err == nil:
		prev = &e
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("procesamiento: leer estado de sin señal de %s: %w", viajeID, err)
	}

	// Un viaje terminal ya lo cerró operacion: no se publica nada y se descarta su estado.
	if v == nil || slices.Contains(estadosTerminales, v.Estado) {
		if prev != nil {
			if _, err := tx.Exec(ctx, `DELETE FROM procesamiento.sin_senal_viaje WHERE viaje_id = $1`, viajeID); err != nil {
				return fmt.Errorf("procesamiento: descartar estado de sin señal de %s: %w", viajeID, err)
			}
		}
		return tx.Commit(ctx)
	}
	if !slices.Contains(estadosEnCurso, v.Estado) {
		return nil
	}

	pl, err := leerPlazos(ctx, tx)
	if err != nil {
		return err
	}
	unidades, otras, err := d.unidadesDe(ctx, *v)
	if err != nil {
		return err
	}
	sin, desde := sinSenal(ahora, pl, unidades)

	var nuevo EstadoSinSenal
	var ev *EventoSinSenal
	var cambia bool
	switch {
	case len(sin) > 0 && canalCaido:
		// Canal caído: no es pérdida de señal de la unidad. No se abre (DEC-170 #3) y
		// una condición ya detectada no suma unidades sin evento (#14c): se congela.
	case len(sin) > 0:
		nuevo, ev, cambia = decidirDetectado(prev, sin, desde)
	case prev != nil && prev.Tipo == TipoSinSenalDetectado:
		causa, err := d.causaRecuperacion(ctx, tx, *v, *prev, unidades, otras, pl)
		if err != nil {
			return err
		}
		n, e := decidirRecuperado(*prev, causa)
		nuevo, ev, cambia = n, &e, true
	}
	if !cambia {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO procesamiento.sin_senal_viaje (viaje_id, `+columnasSinSenal+`)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (viaje_id) DO UPDATE SET
		  tipo = EXCLUDED.tipo, instante = EXCLUDED.instante, unidades_ids = EXCLUDED.unidades_ids,
		  ultimo_recuperado_en = EXCLUDED.ultimo_recuperado_en, unidades_sin_senal = EXCLUDED.unidades_sin_senal`,
		viajeID, nuevo.Tipo, nuevo.Instante, nuevo.UnidadesIDs, nuevo.UltimoRecuperadoEn, nuevo.UnidadesSinSenal); err != nil {
		return fmt.Errorf("procesamiento: guardar estado de sin señal de %s: %w", viajeID, err)
	}
	if ev != nil {
		if err := d.publicar(ctx, tx, viajeID, *ev); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("procesamiento: commit: %w", err)
	}
	if ev != nil {
		d.log.Info("sin señal: transición publicada", slog.String("tipo", ev.Tipo), slog.String("viaje_id", viajeID), slog.Int("unidades", len(ev.UnidadesIDs)))
	}
	return nil
}

// unidadesDe arma las unidades de la escolta con el mismo criterio de
// listarPosicionesViaje: cuenta la que ViajeEnCurso resuelve a este viaje y que
// tiene posición vigente. otras guarda, de las que atienden otro viaje en curso,
// el instante en que entraron a ese otro (causa de que dejen este).
func (d *Detector) unidadesDe(ctx context.Context, v UnidadViaje) (unidades []UnidadEscolta, otras map[string]time.Time, err error) {
	otras = map[string]time.Time{}
	for _, id := range v.UnidadesIDs {
		u := UnidadEscolta{ID: id, Entrada: v.AsignadaEn[id]}
		enCurso, ok, err := d.viajes.ViajeEnCurso(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		if ok && enCurso.ViajeID != v.ViajeID {
			otras[id] = enCurso.AsignadaEn[id]
		}
		if ok && enCurso.ViajeID == v.ViajeID {
			p, err := d.posiciones.PosicionVigente(ctx, id)
			switch {
			case platformerrors.AsCategory(err) == platformerrors.CategoryNoEncontrado:
			case err != nil:
				return nil, nil, err
			default:
				u.Muestra = &Muestra{LocatedAt: p.LocatedAt, Velocidad: p.Velocidad, Estado: p.EstadoVehiculo}
			}
		}
		unidades = append(unidades, u)
	}
	return unidades, otras, nil
}

// causaRecuperacion es el instante de causa del recuperado: el MÁXIMO de las
// causas de las unidades que seguían sin señal en la evaluación anterior (la
// última en volver cierra la condición).
//   - Volvió con una muestra nueva (located_at posterior a detectado_en): el
//     located_at de esa muestra.
//   - Si no (un plazo cambió, o dejó el viaje): el instante del evento que lo
//     causó: cambio de plazo, reasignación (escolta_en), el otro viaje al que
//     entró, o el cambio de enlace o de estado de la unidad.
func (d *Detector) causaRecuperacion(ctx context.Context, tx pgx.Tx, v UnidadViaje, prev EstadoSinSenal, unidades []UnidadEscolta, otras map[string]time.Time, pl Plazos) (time.Time, error) {
	porID := map[string]UnidadEscolta{}
	for _, u := range unidades {
		porID[u.ID] = u
	}
	var causa time.Time
	for _, id := range prev.UnidadesSinSenal {
		u, enEscolta := porID[id]
		if enEscolta && u.Muestra != nil && u.Muestra.LocatedAt.After(prev.Instante) {
			causa = maxTiempo(causa, u.Muestra.LocatedAt)
			continue
		}
		var cambio *time.Time
		if err := tx.QueryRow(ctx, `
			SELECT GREATEST(
			  (SELECT max(cambiada_en) FROM procesamiento.unidad_estado WHERE unidad_id = $1),
			  (SELECT max(e.cambiado_en) FROM procesamiento.enlace_motive e
			    WHERE e.vehiculo_id IN (SELECT vehiculo_id FROM procesamiento.unidad_estado WHERE unidad_id = $1)))`, id).
			Scan(&cambio); err != nil {
			return time.Time{}, fmt.Errorf("procesamiento: causa de recuperación de la unidad %s: %w", id, err)
		}
		causa = maxTiempo(causa, otras[id])
		if cambio != nil {
			causa = maxTiempo(causa, *cambio)
		}
		if !enEscolta && v.EscoltaEn != nil {
			causa = maxTiempo(causa, *v.EscoltaEn)
		}
		if enEscolta && u.Muestra != nil {
			causa = maxTiempo(causa, u.Muestra.LocatedAt, pl.CambiadoEn)
		}
	}
	return causa, nil
}

// publicar escribe el evento en el outbox dentro de la tx del estado.
func (d *Detector) publicar(ctx context.Context, tx pgx.Tx, viajeID string, ev EventoSinSenal) error {
	campo := "detectado_en"
	if ev.Tipo == TipoSinSenalRecuperado {
		campo = "recuperado_en"
	}
	instante := ev.Instante.UTC().Format(time.RFC3339Nano)
	err := d.publicador.Publish(ctx, tx, outbox.Event{
		EventoID:   uuid.NewSHA1(espacioEventos, []byte(viajeID+"|"+ev.Tipo+"|"+instante)).String(),
		Tipo:       ev.Tipo,
		Version:    int(registro.PorTipo[ev.Tipo].Version),
		AgregadoID: viajeID,
		OcurridoEn: ev.Instante,
		Payload:    map[string]any{"viaje_id": viajeID, "unidades_ids": ev.UnidadesIDs, campo: instante},
	})
	if err != nil {
		return fmt.Errorf("procesamiento: publicar %s de %s: %w", ev.Tipo, viajeID, err)
	}
	return nil
}
