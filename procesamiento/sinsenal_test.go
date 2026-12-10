package procesamiento

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
)

var t0s = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func ptr[T any](v T) *T { return &v }

var plazos = Plazos{Frescura: 300 * time.Second, Alerta: 60 * time.Second}

// Las reglas de DEC-165 #2: moving o velocidad > 0 es en marcha; con velocidad
// exactamente 0, off es estacionado y el resto detenido; nil no es 0.
func TestClasificar(t *testing.T) {
	casos := []struct {
		nombre string
		m      Muestra
		quiere claseMovimiento
	}{
		{"moving con velocidad", Muestra{Velocidad: ptr(40.0), Estado: ptr("moving")}, claseEnMarcha},
		{"moving con 0 km/h cuenta en marcha", Muestra{Velocidad: ptr(0.0), Estado: ptr("moving")}, claseEnMarcha},
		{"moving sin velocidad", Muestra{Estado: ptr("moving")}, claseEnMarcha},
		{"off con velocidad > 0", Muestra{Velocidad: ptr(3.0), Estado: ptr("off")}, claseEnMarcha},
		{"on con velocidad 0", Muestra{Velocidad: ptr(0.0), Estado: ptr("on")}, claseDetenido},
		{"sin estado con velocidad 0", Muestra{Velocidad: ptr(0.0)}, claseDetenido},
		{"estado desconocido con velocidad 0", Muestra{Velocidad: ptr(0.0), Estado: ptr("otro")}, claseDetenido},
		{"off con velocidad 0", Muestra{Velocidad: ptr(0.0), Estado: ptr("off")}, claseEstacionado},
		{"velocidad nula sin moving", Muestra{Estado: ptr("on")}, claseOmitida},
		{"velocidad diminuta no es 0", Muestra{Velocidad: ptr(0.01), Estado: ptr("off")}, claseEnMarcha},
	}
	for _, c := range casos {
		if got := c.m.clasificar(); got != c.quiere {
			t.Errorf("%s: clase %d, quería %d", c.nombre, got, c.quiere)
		}
	}
}

func marcha(located time.Time) *Muestra {
	return &Muestra{LocatedAt: located, Velocidad: ptr(50.0), Estado: ptr("moving")}
}

// Borde estricto: con antigüedad igual al plazo todavía hay señal; con 1 µs más, no.
func TestSinSenalBordeEstricto(t *testing.T) {
	u := []UnidadEscolta{{ID: "a", Muestra: marcha(t0s), Entrada: t0s.Add(-time.Hour)}}
	if ids, _ := sinSenal(t0s.Add(60*time.Second), plazos, u); len(ids) != 0 {
		t.Errorf("antigüedad == plazo no debe alertar: %v", ids)
	}
	ids, desde := sinSenal(t0s.Add(60*time.Second+time.Microsecond), plazos, u)
	if !slices.Equal(ids, []string{"a"}) || !desde.Equal(t0s.Add(60*time.Second)) {
		t.Errorf("ids=%v desde=%v", ids, desde)
	}
}

// Detenido rige la frescura de 300 s; estacionado, omitida y sin muestra nunca alertan.
func TestSinSenalPorClase(t *testing.T) {
	ahora := t0s.Add(2 * time.Hour)
	u := []UnidadEscolta{
		{ID: "detenido", Muestra: &Muestra{LocatedAt: ahora.Add(-200 * time.Second), Velocidad: ptr(0.0), Estado: ptr("on")}},
		{ID: "estacionado", Muestra: &Muestra{LocatedAt: t0s, Velocidad: ptr(0.0), Estado: ptr("off")}},
		{ID: "omitida", Muestra: &Muestra{LocatedAt: t0s, Estado: ptr("on")}},
		{ID: "sin-muestra"},
	}
	if ids, _ := sinSenal(ahora, plazos, u); len(ids) != 0 {
		t.Fatalf("detenido a 200 s (< 300 s) y el resto nunca alertan: %v", ids)
	}
	u[0].Muestra.LocatedAt = ahora.Add(-301 * time.Second)
	if ids, _ := sinSenal(ahora, plazos, u); !slices.Equal(ids, []string{"detenido"}) {
		t.Fatalf("detenido a 301 s debe alertar: %v", ids)
	}
}

// Dos unidades: «desde» es la primera en vencer, sin bajar de su entrada al viaje.
func TestSinSenalDosUnidades(t *testing.T) {
	ahora := t0s.Add(time.Hour)
	u := []UnidadEscolta{
		{ID: "b", Muestra: marcha(t0s.Add(10 * time.Minute)), Entrada: t0s},
		{ID: "a", Muestra: marcha(t0s.Add(20 * time.Minute)), Entrada: t0s},
	}
	ids, desde := sinSenal(ahora, plazos, u)
	if !slices.Equal(ids, []string{"a", "b"}) || !desde.Equal(t0s.Add(11*time.Minute)) {
		t.Errorf("ids=%v desde=%v", ids, desde)
	}
	// La entrada al viaje es piso: una unidad con muestra vieja que entró hace poco.
	u[0].Entrada = t0s.Add(50 * time.Minute)
	u[1].Muestra = marcha(ahora) // la otra reporta
	if _, desde := sinSenal(ahora, plazos, u); !desde.Equal(t0s.Add(50 * time.Minute)) {
		t.Errorf("desde debe subir a la entrada al viaje: %v", desde)
	}
}

// DEC-166 #14: por unidad max(vencimiento, entrada al viaje) y se publica el
// MENOR entre unidades. A vence a los 100 s pero entró a los 500 s (cuenta 500 s);
// B vence a los 200 s y entró a los 10 s (cuenta 200 s). Con ambas sin señal a
// los 600 s, detectado_en es 200 s, no 500 s. Con piso de recuperado_en, gana el piso.
func TestDetectadoMenorEntreUnidades(t *testing.T) {
	s := func(n int) time.Time { return t0s.Add(time.Duration(n) * time.Second) }
	u := []UnidadEscolta{
		{ID: "a", Muestra: marcha(s(40)), Entrada: s(500)}, // vence a los 100 s
		{ID: "b", Muestra: marcha(s(140)), Entrada: s(10)}, // vence a los 200 s
	}
	ids, desde := sinSenal(s(600), plazos, u)
	if !slices.Equal(ids, []string{"a", "b"}) || !desde.Equal(s(200)) {
		t.Fatalf("ids=%v desde=%v, se esperaba b y 200 s", ids, desde)
	}
	_, ev, _ := decidirDetectado(nil, ids, desde)
	if ev == nil || !ev.Instante.Equal(s(200)) {
		t.Fatalf("detectado_en debe ser 200 s: %+v", ev)
	}
	// Variante: un recuperado_en previo de 250 s sube el piso a 250 s + 1 µs.
	rec := s(250)
	prev := &EstadoSinSenal{Tipo: TipoSinSenalRecuperado, Instante: rec, UltimoRecuperadoEn: &rec}
	_, ev, _ = decidirDetectado(prev, ids, desde)
	if ev == nil || !ev.Instante.Equal(rec.Add(time.Microsecond)) {
		t.Fatalf("detectado_en debe ser recuperado + 1 µs: %+v", ev)
	}
	// Con el piso por debajo del menor, el menor manda (no el piso).
	rec = s(150)
	prev.Instante, prev.UltimoRecuperadoEn = rec, &rec
	_, ev, _ = decidirDetectado(prev, ids, desde)
	if ev == nil || !ev.Instante.Equal(s(200)) {
		t.Fatalf("con piso 150 s debe seguir 200 s: %+v", ev)
	}
}

// detectado_en = max(desde, último recuperado + 1 µs); con la condición abierta
// solo se actualiza el conjunto de unidades, sin evento.
func TestDecidirDetectado(t *testing.T) {
	n, ev, cambia := decidirDetectado(nil, []string{"a"}, t0s)
	if ev == nil || !cambia || !ev.Instante.Equal(t0s) || n.Tipo != TipoSinSenalDetectado {
		t.Fatalf("primera detección: %+v %+v", n, ev)
	}
	// Piso del último recuperado (secuencia (b) del contrato: R(300), plazo baja a 10 s).
	rec := t0s.Add(300 * time.Second)
	prev := &EstadoSinSenal{Tipo: TipoSinSenalRecuperado, Instante: rec, UltimoRecuperadoEn: &rec}
	_, ev, _ = decidirDetectado(prev, []string{"a"}, rec) // 290 + 10 = 300 == recuperado
	if ev == nil || !ev.Instante.Equal(rec.Add(time.Microsecond)) {
		t.Fatalf("detectado_en debe ser recuperado + 1 µs: %+v", ev)
	}
	// Ya abierta: segunda unidad sin evento; mismo conjunto, sin cambio.
	abierta := &EstadoSinSenal{Tipo: TipoSinSenalDetectado, Instante: t0s, UnidadesIDs: []string{"a"}, UnidadesSinSenal: []string{"a"}}
	n, ev, cambia = decidirDetectado(abierta, []string{"a", "b"}, t0s.Add(time.Minute))
	if ev != nil || !cambia || !slices.Equal(n.UnidadesSinSenal, []string{"a", "b"}) || !n.Instante.Equal(t0s) {
		t.Fatalf("segunda unidad: %+v %+v", n, ev)
	}
	if _, ev, cambia = decidirDetectado(abierta, []string{"a"}, t0s); ev != nil || cambia {
		t.Fatalf("sin cambios no escribe: %v %v", ev, cambia)
	}
}

// recuperado_en = max(causa, detectado_en); lleva las unidades de la evaluación anterior.
func TestDecidirRecuperado(t *testing.T) {
	prev := EstadoSinSenal{Tipo: TipoSinSenalDetectado, Instante: t0s.Add(time.Minute), UnidadesIDs: []string{"a", "b"}, UnidadesSinSenal: []string{"b"}}
	n, ev := decidirRecuperado(prev, t0s) // causa anterior al detectado: se sube
	if !ev.Instante.Equal(prev.Instante) || !slices.Equal(ev.UnidadesIDs, []string{"b"}) {
		t.Fatalf("piso del detectado: %+v", ev)
	}
	if n.UltimoRecuperadoEn == nil || !n.UltimoRecuperadoEn.Equal(ev.Instante) || len(n.UnidadesSinSenal) != 0 {
		t.Fatalf("estado nuevo: %+v", n)
	}
	if _, ev = decidirRecuperado(prev, t0s.Add(time.Hour)); !ev.Instante.Equal(t0s.Add(time.Hour)) {
		t.Fatalf("causa posterior: %+v", ev)
	}
}

// DT-41: la antigüedad de la última muestra en marcha se mide contra la ENTRADA
// de la unidad al viaje, no contra la hora actual.
func TestMuestraVieja(t *testing.T) {
	entrada := t0s
	antes := func(d time.Duration) []UnidadEscolta {
		return []UnidadEscolta{{ID: "a", Muestra: marcha(entrada.Add(-d)), Entrada: entrada}}
	}
	abre := func(ahora time.Time, u []UnidadEscolta) bool {
		ids, _ := sinSenal(ahora, plazos, u)
		return len(ids) > 0
	}

	// 15 días de antigüedad al entrar: sin datos, no abre ni al cabo de horas.
	if abre(entrada.Add(10*time.Minute), antes(15*24*time.Hour)) || abre(entrada.Add(10*time.Hour), antes(15*24*time.Hour)) {
		t.Error("una muestra de hace 15 días al entrar no debe abrir")
	}
	// Borde estricto: exactamente 1 hora cuenta; 1 hora + 1 µs no.
	if !abre(entrada.Add(time.Minute), antes(time.Hour)) {
		t.Error("exactamente 1 hora al entrar debe contar y abrir")
	}
	if abre(entrada.Add(time.Minute), antes(time.Hour+time.Microsecond)) {
		t.Error("más de 1 hora al entrar no debe abrir")
	}
	// Viaje de 10 h con la unidad perdida al poco de entrar: la muestra de 30 min
	// antes de entrar sigue contando aunque hoy tenga 10,5 h (medir contra la hora
	// actual la excluiría).
	if !abre(entrada.Add(10*time.Hour), antes(30*time.Minute)) {
		t.Error("la antigüedad se mide contra la entrada, no contra la hora actual")
	}
	// Pérdida real a las 9 h 59 min de un viaje de 10 h: abre a los 60 s, no antes.
	m := entrada.Add(9*time.Hour + 59*time.Minute)
	u := []UnidadEscolta{{ID: "a", Muestra: marcha(m), Entrada: entrada}}
	if abre(m.Add(60*time.Second), u) || !abre(m.Add(60*time.Second+time.Microsecond), u) {
		t.Error("debe abrir justo después de 60 s")
	}
	// Una muestra vieja en estado detenido no se excluye (la regla es de la muestra en marcha).
	det := []UnidadEscolta{{ID: "a", Muestra: &Muestra{LocatedAt: entrada.Add(-24 * time.Hour), Velocidad: ptr(0.0), Estado: ptr("on")}, Entrada: entrada}}
	if !abre(entrada.Add(time.Minute), det) {
		t.Error("la exclusión aplica solo a la muestra en marcha")
	}
	// Después de reportar en marcha y callarse, sí abre.
	nueva := []UnidadEscolta{{ID: "a", Muestra: marcha(entrada.Add(5 * time.Minute)), Entrada: entrada}}
	if !abre(entrada.Add(7*time.Minute), nueva) {
		t.Error("tras reportar y callarse debe abrir")
	}
}

// Dos unidades: la excluida por muestra vieja no cuenta ni arrastra a la otra;
// sigue siendo UNA condición con las unidades que sí perdieron señal.
func TestMuestraViejaDosUnidades(t *testing.T) {
	entrada := t0s
	u := []UnidadEscolta{
		{ID: "vieja", Muestra: marcha(entrada.Add(-15 * 24 * time.Hour)), Entrada: entrada},
		{ID: "real", Muestra: marcha(entrada.Add(5 * time.Minute)), Entrada: entrada},
	}
	ids, desde := sinSenal(entrada.Add(10*time.Minute), plazos, u)
	if !slices.Equal(ids, []string{"real"}) || !desde.Equal(entrada.Add(6*time.Minute)) {
		t.Fatalf("solo debe contar la unidad real: ids=%v desde=%v", ids, desde)
	}
	if ids, _ := sinSenal(entrada.Add(10*time.Minute), plazos, u[:1]); len(ids) != 0 {
		t.Error("con solo la unidad vieja no debe abrir")
	}
}

type sondeoFijo struct {
	t  time.Time
	ok bool
}

func (s sondeoFijo) Ultimo() (time.Time, bool) { return s.t, s.ok }

// El aviso del sondeo estancado sale una vez al pasar el umbral y luego cada 5 min,
// no en cada pasada; un avance lo reinicia.
func TestVigilarSondeoAvisaConLimite(t *testing.T) {
	var buf bytes.Buffer
	reloj := &relojMutable{t: t0s}
	d := &Detector{reloj: reloj, log: slog.New(slog.NewJSONHandler(&buf, nil))}
	avisos := func() int { return strings.Count(buf.String(), "no avanza") }
	pasada := func(adelanto time.Duration, ultimo time.Time, ok bool) {
		reloj.avanzar(adelanto)
		d.vigilarSondeo(ultimo, ok)
	}

	pasada(0, t0s, true)
	pasada(time.Minute, t0s, true) // bajo el umbral
	if avisos() != 0 {
		t.Fatalf("no debía avisar bajo el umbral: %s", buf.String())
	}
	pasada(time.Minute+time.Second, t0s, true) // 2 min 1 s sin avance
	pasada(5*time.Second, t0s, true)
	pasada(4*time.Minute, t0s, true) // < 5 min desde el aviso
	if avisos() != 1 {
		t.Fatalf("un solo aviso hasta cumplir 5 min: %d", avisos())
	}
	pasada(time.Minute, t0s, true)
	if avisos() != 2 {
		t.Fatalf("debía repetir a los 5 min: %d", avisos())
	}
	pasada(time.Second, t0s.Add(time.Minute), true) // avanzó: se reinicia
	pasada(10*time.Minute, t0s.Add(time.Minute), true)
	if avisos() != 3 {
		t.Fatalf("tras un avance, un estancamiento nuevo avisa de nuevo: %d", avisos())
	}
}

// Sin sondeo desde el arranque (p. ej. sin API key o con 401 permanente) también avisa.
func TestVigilarSondeoSinSondeoAvisa(t *testing.T) {
	var buf bytes.Buffer
	reloj := &relojMutable{t: t0s}
	d := &Detector{reloj: reloj, log: slog.New(slog.NewJSONHandler(&buf, nil))}
	d.vigilarSondeo(time.Time{}, false)
	reloj.avanzar(avisoSondeoSinAvance + time.Second)
	d.vigilarSondeo(time.Time{}, false)
	if !strings.Contains(buf.String(), `"hubo_sondeo_desde_el_arranque":false`) {
		t.Fatalf("falta el aviso: %s", buf.String())
	}
}

// Evaluar debe llamar a vigilarSondeo: sin sondeo (ok=false) no toca la base, así
// que basta un detector sin pool. Quitar la llamada deja la suite sin este aviso.
func TestEvaluarAvisaSondeoEstancado(t *testing.T) {
	var buf bytes.Buffer
	reloj := &relojMutable{t: t0s}
	d := &Detector{reloj: reloj, sondeo: &SondeoExitoso{}, log: slog.New(slog.NewJSONHandler(&buf, nil))}
	if err := d.Evaluar(context.Background()); err != nil {
		t.Fatal(err)
	}
	reloj.avanzar(avisoSondeoSinAvance + time.Second)
	if err := d.Evaluar(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Count(buf.String(), "no avanza") != 1 {
		t.Fatalf("Evaluar debía emitir el aviso una vez: %s", buf.String())
	}
}

// Tras un aviso, un avance del sondeo reinicia la cuenta: un estancamiento nuevo
// avisa a los 2 min aunque no hayan pasado 5 min del aviso anterior.
func TestVigilarSondeoAvanceReiniciaLaCuenta(t *testing.T) {
	var buf bytes.Buffer
	reloj := &relojMutable{t: t0s}
	d := &Detector{reloj: reloj, log: slog.New(slog.NewJSONHandler(&buf, nil))}
	d.vigilarSondeo(t0s, true)
	reloj.avanzar(avisoSondeoSinAvance + time.Second)
	d.vigilarSondeo(t0s, true) // aviso 1
	reloj.avanzar(time.Second)
	d.vigilarSondeo(t0s.Add(time.Minute), true)       // avanzó: reinicia
	reloj.avanzar(avisoSondeoSinAvance + time.Second) // 2 min 3 s desde el aviso 1, < 5 min
	d.vigilarSondeo(t0s.Add(time.Minute), true)
	if n := strings.Count(buf.String(), "no avanza"); n != 2 {
		t.Fatalf("el estancamiento posterior al avance debía avisar (2 avisos), hubo %d", n)
	}
}
