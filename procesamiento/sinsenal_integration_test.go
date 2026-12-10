package procesamiento_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	platformpgxpool "github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
	"github.com/google/uuid"
)

func parametros(e *entorno) *procesamiento.ProyeccionParametro {
	return procesamiento.NuevaProyeccionParametro(&platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol})
}

func parametroEv(e *entorno, p *procesamiento.ProyeccionParametro, eventoID, nombre string, valor int, cambiado time.Time) error {
	payload := fmt.Sprintf(`{"nombre":%q,"valor_segundos":%d,"cambiado_en":%q}`, nombre, valor, cambiado.Format(time.RFC3339Nano))
	return p.Procesar(e.ctx, bus.Sobre{EventoID: eventoID, Tipo: procesamiento.TipoParametro, Payload: []byte(payload)})
}

// relojMutable permite avanzar el «ahora» del detector entre pasadas.
type relojMutable struct{ t time.Time }

func (r *relojMutable) Ahora() time.Time { return r.t }

// Ultimo hace que el último sondeo exitoso coincida con el reloj: las pruebas
// que no tratan la fase del polling miden la edad contra su «ahora».
func (r *relojMutable) Ultimo() (time.Time, bool) { return r.t, true }

func detectorDe(t *testing.T, e *entorno, r *relojMutable) *procesamiento.Detector {
	t.Helper()
	pool := &platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol}
	d, err := procesamiento.NuevoDetector(pool, proyeccion(e), e.store, r, r, 0, nil)
	requiere(t, err)
	return d
}

// muestraEn fija la posición actual de la unidad (solo si es más reciente, como
// el almacén) y la enlaza a un vehículo propio la primera vez.
func muestraEn(t *testing.T, e *entorno, unidad string, located time.Time, kph *float64, estado string) {
	t.Helper()
	vehicle := "m-" + unidad
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.enlace_motive WHERE vehicle_id = $1`, vehicle).Scan(&n))
	if n == 0 {
		enlazar(t, e, vehicle, unidad)
	}
	_, err := e.pool.Exec(e.ctx, `
		INSERT INTO procesamiento.posicion_actual
		  (unidad_id, fuente, objeto, vehicle_id, lat, lon, located_at, received_at, velocidad, estado_vehiculo, payload, dedup_key)
		VALUES ($1, 'motive', 'unidad', $2, 10.5, -20.25, $3::timestamptz, $3::timestamptz, $4, $5, '{}', $1 || $3::timestamptz::text)
		ON CONFLICT (unidad_id) DO UPDATE SET located_at = EXCLUDED.located_at, velocidad = EXCLUDED.velocidad,
		  estado_vehiculo = EXCLUDED.estado_vehiculo, dedup_key = EXCLUDED.dedup_key
		WHERE EXCLUDED.located_at > procesamiento.posicion_actual.located_at`,
		unidad, vehicle, located, kph, estado)
	requiere(t, err)
}

func enMarcha(t *testing.T, e *entorno, unidad string, located time.Time) {
	t.Helper()
	v := 50.0
	muestraEn(t, e, unidad, located, &v, "moving")
}

type eventoSalida struct {
	Tipo     string
	Agregado string
	Payload  map[string]any
}

func (ev eventoSalida) instante() time.Time {
	campo := "detectado_en"
	if ev.Tipo == procesamiento.TipoSinSenalRecuperado {
		campo = "recuperado_en"
	}
	s, _ := ev.Payload[campo].(string)
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t
}

func (ev eventoSalida) unidades() []string {
	var out []string
	for _, u := range ev.Payload["unidades_ids"].([]any) {
		out = append(out, u.(string))
	}
	return out
}

func salidas(t *testing.T, e *entorno) []eventoSalida {
	t.Helper()
	filas, err := e.pool.Query(e.ctx, `SELECT tipo, agregado_id, payload FROM procesamiento.outbox ORDER BY id`)
	requiere(t, err)
	defer filas.Close()
	var out []eventoSalida
	for filas.Next() {
		var ev eventoSalida
		var raw []byte
		requiere(t, filas.Scan(&ev.Tipo, &ev.Agregado, &raw))
		requiere(t, json.Unmarshal(raw, &ev.Payload))
		out = append(out, ev)
	}
	requiere(t, filas.Err())
	return out
}

func tipos(evs []eventoSalida) []string {
	var out []string
	for _, ev := range evs {
		out = append(out, ev.Tipo)
	}
	return out
}

func igualHora(t *testing.T, nombre string, got, quiere time.Time) {
	t.Helper()
	if !got.Equal(quiere) {
		t.Errorf("%s = %s, quería %s", nombre, got.Format(time.RFC3339Nano), quiere.Format(time.RFC3339Nano))
	}
}

const (
	viajeA = "aaaaaaaa-0000-4000-8000-000000000001"
	unid1  = "11111111-0000-4000-8000-000000000001"
	unid2  = "11111111-0000-4000-8000-000000000002"
)

// enTransito crea un viaje EN_TRANSITO con la escolta dada, asignada 3 h antes de ahoraPrueba.
func enTransito(t *testing.T, e *entorno, id string, unidades ...string) {
	t.Helper()
	viajeDe(t, e, proyeccion(e), id, "c-"+id, "EN_TRANSITO", ahoraPrueba.Add(-3*time.Hour), ahoraPrueba.Add(-2*time.Hour), unidades...)
}

// parametro.cambiado: valor y cambiado_en juntos, defaults sin evento, el más
// reciente gana aunque llegue desordenado, una reentrega o uno anterior no
// cambian nada, y un reinicio conserva lo guardado.
func TestParametroCambiado(t *testing.T) {
	e := preparar(t)
	p := parametros(e)
	pl, err := p.Plazos(e.ctx)
	requiere(t, err)
	if pl.Frescura != 300*time.Second || pl.Alerta != 90*time.Second || !pl.CambiadoEn.IsZero() {
		t.Fatalf("sin eventos rigen 300 s y 90 s: %+v", pl)
	}

	id := uuid.NewString()
	requiere(t, parametroEv(e, p, id, procesamiento.ParametroAlertaSinSenal, 30, h(10)))
	requiere(t, parametroEv(e, p, uuid.NewString(), procesamiento.ParametroFrescura, 120, h(11)))
	// Anterior al guardado: se descarta. Reentrega con el mismo evento_id: no-op.
	requiere(t, parametroEv(e, p, uuid.NewString(), procesamiento.ParametroAlertaSinSenal, 99, h(9)))
	requiere(t, parametroEv(e, p, id, procesamiento.ParametroAlertaSinSenal, 77, h(12)))
	// Republicación del mismo valor con su cambiado_en original y otro evento_id: no-op.
	requiere(t, parametroEv(e, p, uuid.NewString(), procesamiento.ParametroAlertaSinSenal, 31, h(10)))
	// Ignorados sin error: nombre desconocido y valor no positivo.
	requiere(t, parametroEv(e, p, uuid.NewString(), "otro_parametro", 5, h(13)))
	requiere(t, parametroEv(e, p, uuid.NewString(), procesamiento.ParametroFrescura, 0, h(13)))

	pl, err = parametros(e).Plazos(e.ctx) // «reinicio»: otra instancia, misma base
	requiere(t, err)
	if pl.Alerta != 30*time.Second || pl.Frescura != 120*time.Second {
		t.Fatalf("plazos persistidos: %+v", pl)
	}
	igualHora(t, "cambiado_en", pl.CambiadoEn, h(11))

	// Gana el más reciente aunque llegue después de uno viejo.
	requiere(t, parametroEv(e, p, uuid.NewString(), procesamiento.ParametroAlertaSinSenal, 45, h(14)))
	if pl, _ = p.Plazos(e.ctx); pl.Alerta != 45*time.Second {
		t.Fatalf("el más reciente debía ganar: %+v", pl)
	}
}

// Una unidad en marcha que pasa el tiempo de alerta abre sin_senal.detectado con
// detectado_en = located_at + plazo; repetir la pasada no duplica; al volver a
// reportar sale recuperado con el located_at de la muestra; y un segundo hueco
// publica otro detectado posterior al recuperado.
func TestSinSenalUnaUnidad(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	r := &relojMutable{t: ahoraPrueba}
	d := detectorDe(t, e, r)

	enMarcha(t, e, unid1, ahoraPrueba.Add(-50*time.Second))
	requiere(t, d.Evaluar(e.ctx))
	if evs := salidas(t, e); len(evs) != 0 {
		t.Fatalf("a 50 s no hay alerta: %v", tipos(evs))
	}

	r.t = ahoraPrueba.Add(50 * time.Second) // antigüedad 100 s
	requiere(t, d.Evaluar(e.ctx))
	requiere(t, d.Evaluar(e.ctx)) // reentrega: no duplica
	evs := salidas(t, e)
	if len(evs) != 1 || evs[0].Tipo != procesamiento.TipoSinSenalDetectado || evs[0].Agregado != viajeA {
		t.Fatalf("esperaba un detectado del viaje: %+v", evs)
	}
	igualHora(t, "detectado_en", evs[0].instante(), ahoraPrueba.Add(40*time.Second))
	if !slices.Equal(evs[0].unidades(), []string{unid1}) || evs[0].Payload["viaje_id"] != viajeA {
		t.Errorf("payload: %+v", evs[0].Payload)
	}

	vuelve := ahoraPrueba.Add(55 * time.Second)
	enMarcha(t, e, unid1, vuelve)
	r.t = ahoraPrueba.Add(56 * time.Second)
	requiere(t, d.Evaluar(e.ctx))
	requiere(t, d.Evaluar(e.ctx))
	evs = salidas(t, e)
	if !slices.Equal(tipos(evs), []string{"sin_senal.detectado", "sin_senal.recuperado"}) {
		t.Fatalf("secuencia: %v", tipos(evs))
	}
	igualHora(t, "recuperado_en", evs[1].instante(), vuelve)

	// Segundo hueco: el nuevo detectado es posterior al recuperado.
	r.t = vuelve.Add(2 * time.Minute)
	requiere(t, d.Evaluar(e.ctx))
	evs = salidas(t, e)
	if len(evs) != 3 || evs[2].Tipo != procesamiento.TipoSinSenalDetectado {
		t.Fatalf("segundo ciclo: %v", tipos(evs))
	}
	igualHora(t, "detectado_en 2", evs[2].instante(), vuelve.Add(90*time.Second))
}

// Un viaje con dos unidades tiene UNA condición: se abre con la primera que
// pierde la señal, la segunda no publica, y se cierra cuando las dos vuelven.
func TestSinSenalDosUnidadesUnaCondicion(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1, unid2)
	r := &relojMutable{t: ahoraPrueba}
	d := detectorDe(t, e, r)

	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second)) // ya vencida
	enMarcha(t, e, unid2, ahoraPrueba.Add(-10*time.Second))
	requiere(t, d.Evaluar(e.ctx))
	evs := salidas(t, e)
	if len(evs) != 1 || !slices.Equal(evs[0].unidades(), []string{unid1}) {
		t.Fatalf("solo la primera unidad: %+v", evs)
	}
	igualHora(t, "detectado_en", evs[0].instante(), ahoraPrueba.Add(-30*time.Second))

	r.t = ahoraPrueba.Add(2 * time.Minute) // la segunda también pierde la señal
	requiere(t, d.Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 1 {
		t.Fatalf("la segunda unidad no publica: %d eventos", got)
	}

	// La primera vuelve; la segunda sigue sin señal: nada.
	enMarcha(t, e, unid1, r.t.Add(-time.Second))
	requiere(t, d.Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 1 {
		t.Fatalf("con una unidad aún sin señal no hay recuperado: %d eventos", got)
	}

	// Vuelve la segunda: un solo recuperado, con ella y su located_at.
	vuelve := r.t.Add(5 * time.Second)
	enMarcha(t, e, unid2, vuelve)
	r.t = vuelve.Add(time.Second)
	requiere(t, d.Evaluar(e.ctx))
	evs = salidas(t, e)
	if len(evs) != 2 || evs[1].Tipo != procesamiento.TipoSinSenalRecuperado {
		t.Fatalf("secuencia: %v", tipos(evs))
	}
	if !slices.Equal(evs[1].unidades(), []string{unid2}) {
		t.Errorf("las que seguían sin señal: %v", evs[1].unidades())
	}
	igualHora(t, "recuperado_en", evs[1].instante(), vuelve)
}

// Estacionado nunca alerta; detenido rige la frescura de 300 s; sin posición ni
// viaje en curso tampoco hay alerta.
func TestSinSenalSoloEnMarchaAlertaAlMinuto(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1, unid2)
	// Un viaje aún sin salir no se evalúa aunque su unidad esté callada.
	viajeDe(t, e, proyeccion(e), "bbbbbbbb-0000-4000-8000-000000000002", "c2", "ASIGNADO", ahoraPrueba.Add(-3*time.Hour), ahoraPrueba, "u-otra")
	enMarcha(t, e, "u-otra", ahoraPrueba.Add(-time.Hour))
	r := &relojMutable{t: ahoraPrueba}
	d := detectorDe(t, e, r)

	cero := 0.0
	muestraEn(t, e, unid1, ahoraPrueba.Add(-6*time.Hour), &cero, "off") // estacionado
	muestraEn(t, e, unid2, ahoraPrueba.Add(-200*time.Second), &cero, "on")
	requiere(t, d.Evaluar(e.ctx))
	if evs := salidas(t, e); len(evs) != 0 {
		t.Fatalf("estacionado, detenido a 200 s y viaje sin salir no alertan: %v", tipos(evs))
	}
	r.t = ahoraPrueba.Add(101 * time.Second) // detenido a 301 s
	requiere(t, d.Evaluar(e.ctx))
	evs := salidas(t, e)
	if len(evs) != 1 || !slices.Equal(evs[0].unidades(), []string{unid2}) {
		t.Fatalf("detenido a 301 s debe alertar solo a esa unidad: %+v", evs)
	}
	igualHora(t, "detectado_en", evs[0].instante(), ahoraPrueba.Add(-200*time.Second).Add(300*time.Second))
}

// El tiempo de alerta sale del parámetro persistido, también tras un reinicio.
func TestSinSenalUsaElParametroPersistido(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	requiere(t, parametroEv(e, parametros(e), uuid.NewString(), procesamiento.ParametroAlertaSinSenal, 10, h(1)))
	enMarcha(t, e, unid1, ahoraPrueba.Add(-15*time.Second))
	d := detectorDe(t, e, &relojMutable{t: ahoraPrueba}) // instancia nueva: lee de la base
	requiere(t, d.Evaluar(e.ctx))
	evs := salidas(t, e)
	if len(evs) != 1 {
		t.Fatalf("con 10 s, 15 s de silencio alertan: %v", tipos(evs))
	}
	igualHora(t, "detectado_en", evs[0].instante(), ahoraPrueba.Add(-5*time.Second))
}

// Reinicio: el estado persistido evita repetir el detectado y reconcilia el
// recuperado que no alcanzó a salir mientras tracking estuvo caído.
func TestSinSenalReconciliaAlArrancar(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	d := detectorDe(t, e, &relojMutable{t: ahoraPrueba})
	requiere(t, d.Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 1 {
		t.Fatalf("detectado: %d eventos", got)
	}

	// Reinicio sin cambios: no repite.
	requiere(t, detectorDe(t, e, &relojMutable{t: ahoraPrueba.Add(time.Second)}).Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 1 {
		t.Fatalf("el reinicio repitió el detectado: %d eventos", got)
	}

	// Mientras estaba caído la unidad volvió: al arrancar publica el recuperado faltante.
	vuelve := ahoraPrueba.Add(30 * time.Second)
	enMarcha(t, e, unid1, vuelve)
	requiere(t, detectorDe(t, e, &relojMutable{t: ahoraPrueba.Add(40 * time.Second)}).Evaluar(e.ctx))
	evs := salidas(t, e)
	if !slices.Equal(tipos(evs), []string{"sin_senal.detectado", "sin_senal.recuperado"}) {
		t.Fatalf("secuencia: %v", tipos(evs))
	}
	igualHora(t, "recuperado_en", evs[1].instante(), vuelve)
}

// El estado y el outbox se escriben juntos: si el outbox falla, no queda estado,
// y la pasada siguiente publica el detectado.
func TestSinSenalEstadoYOutboxAtomicos(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	d := detectorDe(t, e, &relojMutable{t: ahoraPrueba})

	if _, err := e.admin.Exec(e.ctx, `ALTER TABLE procesamiento.outbox ADD CONSTRAINT rompe CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	if err := d.Evaluar(e.ctx); err == nil {
		t.Fatal("con el outbox roto la pasada debía fallar")
	}
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.sin_senal_viaje`).Scan(&n))
	if n != 0 {
		t.Fatalf("el estado se persistió sin su evento: %d filas", n)
	}
	if _, err := e.admin.Exec(e.ctx, `ALTER TABLE procesamiento.outbox DROP CONSTRAINT rompe`); err != nil {
		t.Fatal(err)
	}
	requiere(t, d.Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 1 {
		t.Fatalf("tras reparar el outbox: %d eventos", got)
	}
}

// Una reasignación que saca a la última unidad sin señal recupera con el
// reasignado_en; un viaje que termina descarta su estado sin publicar.
func TestSinSenalReasignacionYTermino(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	enMarcha(t, e, unid2, ahoraPrueba.Add(-5*time.Second))
	d := detectorDe(t, e, &relojMutable{t: ahoraPrueba})
	requiere(t, d.Evaluar(e.ctx))

	reasignado := ahoraPrueba.Add(10 * time.Second)
	requiere(t, enviar(t, e, proyeccion(e), "viaje.reasignado",
		fmt.Sprintf(`{"viaje_id":%q,"unidades_ids":[%q],"reasignado_en":%q}`, viajeA, unid2, reasignado.Format(time.RFC3339Nano))))
	d = detectorDe(t, e, &relojMutable{t: ahoraPrueba.Add(15 * time.Second)})
	requiere(t, d.Evaluar(e.ctx))
	evs := salidas(t, e)
	if !slices.Equal(tipos(evs), []string{"sin_senal.detectado", "sin_senal.recuperado"}) {
		t.Fatalf("secuencia: %v", tipos(evs))
	}
	igualHora(t, "recuperado_en", evs[1].instante(), reasignado)
	if !slices.Equal(evs[1].unidades(), []string{unid1}) {
		t.Errorf("la unidad que salió: %v", evs[1].unidades())
	}

	// Nuevo hueco, y el viaje termina: se descarta el estado y no se publica nada.
	d = detectorDe(t, e, &relojMutable{t: ahoraPrueba.Add(3 * time.Minute)})
	requiere(t, d.Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 3 {
		t.Fatalf("segundo detectado: %d eventos", got)
	}
	requiere(t, enviar(t, e, proyeccion(e), "viaje.estado_cambiado",
		fmt.Sprintf(`{"viaje_id":%q,"a_estado":"CERRADO","cambiado_en":%q}`, viajeA, ahoraPrueba.Add(4*time.Minute).Format(time.RFC3339))))
	requiere(t, d.Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 3 {
		t.Fatalf("un viaje terminal no publica: %d eventos", got)
	}
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.sin_senal_viaje`).Scan(&n))
	if n != 0 {
		t.Fatalf("el estado del viaje terminal debía descartarse: %d filas", n)
	}
}

// detectorConSondeo arma un detector cuyo reloj y último sondeo son distintos.
func detectorConSondeo(t *testing.T, e *entorno, reloj time.Time, s *procesamiento.SondeoExitoso) *procesamiento.Detector {
	t.Helper()
	pool := &platformpgxpool.Pool{Pool: e.pool, Role: migrations.Rol}
	d, err := procesamiento.NuevoDetector(pool, proyeccion(e), e.store, &relojMutable{t: reloj}, s, 0, nil)
	requiere(t, err)
	return d
}

// La edad se mide contra el último sondeo exitoso, no contra el reloj (DEC-170):
// con el plazo de 90 s, una muestra de 100 s al reloj pero 40 s al sondeo no
// alerta (falla si se vuelve a medir contra el reloj); una de 100 s al sondeo sí.
func TestSinSenalMideLaEdadAlUltimoSondeo(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	s := &procesamiento.SondeoExitoso{}
	sondeo := ahoraPrueba.Add(-60 * time.Second)
	s.Marcar(sondeo)
	d := detectorConSondeo(t, e, ahoraPrueba, s)

	enMarcha(t, e, unid1, ahoraPrueba.Add(-100*time.Second)) // 100 s al reloj, 40 s al sondeo
	requiere(t, d.Evaluar(e.ctx))
	if evs := salidas(t, e); len(evs) != 0 {
		t.Fatalf("40 s al último sondeo no alertan: %v", tipos(evs))
	}

	if _, err := e.pool.Exec(e.ctx, `UPDATE procesamiento.posicion_actual SET located_at = $1, received_at = $1`, sondeo.Add(-100*time.Second)); err != nil {
		t.Fatal(err)
	}
	requiere(t, d.Evaluar(e.ctx))
	evs := salidas(t, e)
	if len(evs) != 1 || evs[0].Tipo != procesamiento.TipoSinSenalDetectado {
		t.Fatalf("100 s al último sondeo alertan: %v", tipos(evs))
	}
	igualHora(t, "detectado_en", evs[0].instante(), sondeo.Add(-10*time.Second)) // located_at + 90 s
}

// Un sondeo fallido no marca el instante: con Motive caído el reloj avanza pero
// la edad no, y no se abren condiciones nuevas. Sin sondeo desde el arranque no
// se evalúa nada, ni con una muestra vieja.
func TestSinSenalSinSondeoNoEvaluaYElCanalCaidoNoAbre(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-10*time.Minute))
	s := &procesamiento.SondeoExitoso{}
	requiere(t, detectorConSondeo(t, e, ahoraPrueba, s).Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 0 {
		t.Fatalf("sin sondeo desde el arranque no se evalúa: %d eventos", got)
	}

	// Último sondeo exitoso con la muestra en tiempo; luego Motive cae 10 min (no se marca nada).
	s.Marcar(ahoraPrueba.Add(-10*time.Minute + 30*time.Second))
	requiere(t, detectorConSondeo(t, e, ahoraPrueba.Add(10*time.Minute), s).Evaluar(e.ctx))
	if got := len(salidas(t, e)); got != 0 {
		t.Fatalf("con el canal caído no se abre SIN_SENAL: %d eventos", got)
	}
}

// Sin sondeo exitoso el detector no evalúa NADA: una condición abierta no se cierra
// y el estado de un viaje terminal no se descarta (falla si se quita la guarda
// `!ok` de Evaluar: «ahora» valdría 1970 y se cerraría y descartaría todo).
func TestSinSenalSinSondeoNoCierraNiDescarta(t *testing.T) {
	e := preparar(t)
	enTransito(t, e, viajeA, unid1)
	enMarcha(t, e, unid1, ahoraPrueba.Add(-120*time.Second))
	requiere(t, detectorDe(t, e, &relojMutable{t: ahoraPrueba}).Evaluar(e.ctx))
	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado"}) {
		t.Fatalf("precondición: %v", got)
	}

	vacio := detectorConSondeo(t, e, ahoraPrueba.Add(time.Minute), &procesamiento.SondeoExitoso{})
	requiere(t, vacio.Evaluar(e.ctx))
	requiere(t, enviar(t, e, proyeccion(e), "viaje.estado_cambiado",
		fmt.Sprintf(`{"viaje_id":%q,"a_estado":"CERRADO","cambiado_en":%q}`, viajeA, ahoraPrueba.Add(2*time.Minute).Format(time.RFC3339))))
	requiere(t, vacio.Evaluar(e.ctx))

	if got := tipos(salidas(t, e)); !slices.Equal(got, []string{"sin_senal.detectado"}) {
		t.Fatalf("sin sondeo no se publica nada nuevo: %v", got)
	}
	var n int
	requiere(t, e.pool.QueryRow(e.ctx, `SELECT count(*) FROM procesamiento.sin_senal_viaje`).Scan(&n))
	if n != 1 {
		t.Fatalf("sin sondeo no se descarta el estado: %d filas", n)
	}
}
