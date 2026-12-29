package procesamiento

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/google/uuid"
)

const direccionSecreta = "CALLE-SECRETA-4417"

var relojFlota = time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)

// idN da un UUID con orden numérico: idN(1) < idN(2) también como texto.
func idN(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

var clienteUno = "0b1d9a3e-52a4-4f0b-8f3e-6c2f7a9d4b10"

type viajesFlotaFalso struct {
	todos   []UnidadViaje // ya en orden por viaje_id
	llamada struct {
		todos    bool
		clientes []string
		despues  string
		limite   int
	}
	err error
}

func (f *viajesFlotaFalso) ViajesEnCurso(_ context.Context, todos bool, clientes []string, despues string, limite int) ([]UnidadViaje, error) {
	f.llamada.todos, f.llamada.clientes, f.llamada.despues, f.llamada.limite = todos, clientes, despues, limite
	if f.err != nil {
		return nil, f.err
	}
	var out []UnidadViaje
	for _, v := range f.todos {
		if (todos || sliceContiene(clientes, v.ClienteID)) && v.ViajeID > despues && len(out) < limite {
			out = append(out, v)
		}
	}
	return out, nil
}

func sliceContiene(s []string, x string) bool {
	for _, y := range s {
		if y == x {
			return true
		}
	}
	return false
}

type posFlotaFalso struct {
	porViaje map[string][]procclient.PosicionUnidad
	err      error
	retardo  func(id uuid.UUID) time.Duration
}

func (f posFlotaFalso) Listar(_ context.Context, id uuid.UUID) (procclient.PosicionesViaje, error) {
	if f.retardo != nil {
		time.Sleep(f.retardo(id))
	}
	if f.err != nil {
		return procclient.PosicionesViaje{}, f.err
	}
	return procclient.PosicionesViaje{ViajeId: id, Posiciones: f.porViaje[id.String()]}, nil
}

type afectadosFalso map[string]bool

func (f afectadosFalso) Afectado(_ context.Context, id uuid.UUID) (bool, error) {
	return f[id.String()], nil
}

type canalContado struct {
	e     EstadoCanal
	err   error
	veces atomic.Int32
}

func (c *canalContado) Estado(context.Context) (EstadoCanal, error) {
	c.veces.Add(1)
	return c.e, c.err
}

type entornoFlota struct {
	viajes *viajesFlotaFalso
	canal  *canalContado
	logs   *bytes.Buffer
	h      http.Handler
}

func nuevaFlota(n int, pos posFlotaFalso, afectados afectadosFalso) *entornoFlota {
	e := &entornoFlota{viajes: &viajesFlotaFalso{}, canal: &canalContado{}, logs: &bytes.Buffer{}}
	for i := 1; i <= n; i++ {
		e.viajes.todos = append(e.viajes.todos, UnidadViaje{ViajeID: idN(i), ClienteID: clienteUno, Estado: "EN_TRANSITO"})
	}
	log := slog.New(slog.NewJSONHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	mux := http.NewServeMux()
	nuevaLecturaFlota(e.viajes, pos, afectados, e.canal, RelojFunc(func() time.Time { return relojFlota }), log).Routes(mux, autenticadorFalso{})
	e.h = mux
	return e
}

func (e *entornoFlota) pedir(token string, q url.Values) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, "/api/v1/flota/estado-vivo?"+q.Encode(), nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	e.h.ServeHTTP(w, r)
	return w
}

func (e *entornoFlota) ok(t *testing.T, q url.Values) (procclient.EstadoVivoFlota, string) {
	t.Helper()
	w := e.pedir(tokenOK, q)
	if w.Code != 200 {
		t.Fatalf("status = %d: %s", w.Code, w.Body)
	}
	var r procclient.EstadoVivoFlota
	if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	return r, w.Body.String()
}

func todosQ() url.Values { return url.Values{"alcance": {"todos"}} }

func TestFlotaParametrosInvalidosSon400(t *testing.T) {
	cursorBueno := codificarCursorFlota(uuid.MustParse(idN(1)))
	raw, _ := base64.RawURLEncoding.DecodeString(cursorBueno)
	malCRC := append([]byte(nil), raw...)
	malCRC[1] ^= 0xff
	otraVersion := append([]byte(nil), raw...)
	otraVersion[0] = 2
	// Con el CRC recalculado, solo la versión lo distingue de un cursor bueno.
	binary.BigEndian.PutUint32(otraVersion[1:5], crc32.ChecksumIEEE(append([]byte{otraVersion[0]}, otraVersion[5:]...)))
	muchos := make([]string, maxClientesFlota+1)
	for i := range muchos {
		muchos[i] = uuid.NewString()
	}
	casos := map[string]url.Values{
		"sin alcance":                    {},
		"alcance desconocido":            {"alcance": {"todo"}},
		"alcance vacío":                  {"alcance": {""}},
		"alcance repetido":               {"alcance": {"todos", "clientes"}},
		"todos con cliente_id":           {"alcance": {"todos"}, "cliente_id": {clienteUno}},
		"más de 150 cliente_id":          {"alcance": {"clientes"}, "cliente_id": muchos},
		"cliente_id no es uuid":          {"alcance": {"clientes"}, "cliente_id": {"cli-a"}},
		"cliente_id vacío":               {"alcance": {"clientes"}, "cliente_id": {""}},
		"cursor vacío":                   {"alcance": {"todos"}, "cursor": {""}},
		"cursor base64 de un UUID":       {"alcance": {"todos"}, "cursor": {base64.RawURLEncoding.EncodeToString([]byte(idN(1)))}},
		"cursor es un UUID":              {"alcance": {"todos"}, "cursor": {idN(1)}},
		"cursor basura":                  {"alcance": {"todos"}, "cursor": {"!!!"}},
		"cursor con crc mal":             {"alcance": {"todos"}, "cursor": {base64.RawURLEncoding.EncodeToString(malCRC)}},
		"cursor de otra versión":         {"alcance": {"todos"}, "cursor": {base64.RawURLEncoding.EncodeToString(otraVersion)}},
		"cursor truncado":                {"alcance": {"todos"}, "cursor": {cursorBueno[:len(cursorBueno)-2]}},
		"cursor con relleno":             {"alcance": {"todos"}, "cursor": {cursorBueno + "="}},
		"cursor repetido":                {"alcance": {"todos"}, "cursor": {cursorBueno, cursorBueno}},
		"cursor del bff (ejemplo corto)": {"alcance": {"todos"}, "cursor": {"Qk7r2uXn9sVwL0eT4yHcAg"}},
	}
	for nombre, q := range casos {
		t.Run(nombre, func(t *testing.T) {
			e := nuevaFlota(3, posFlotaFalso{}, nil)
			if w := e.pedir(tokenOK, q); w.Code != 400 {
				t.Fatalf("status = %d: %s", w.Code, w.Body)
			}
			if e.viajes.llamada.limite != 0 {
				t.Fatal("una petición inválida no debe llegar a la base")
			}
		})
	}
}

func TestFlotaCursorViajaIdaYVuelta(t *testing.T) {
	c := codificarCursorFlota(uuid.MustParse(idN(7)))
	if strings.Contains(c, idN(7)) || strings.Contains(c, strings.ReplaceAll(idN(7), "-", "")) {
		t.Fatalf("el cursor se lee como viaje_id: %q", c)
	}
	if got, err := decodificarCursorFlota(c); err != nil || got != idN(7) {
		t.Fatalf("decodificar = %q, %v", got, err)
	}
}

func TestFlotaClientesSinIdsEsVacio(t *testing.T) {
	e := nuevaFlota(3, posFlotaFalso{}, nil)
	r, cuerpo := e.ok(t, url.Values{"alcance": {"clientes"}})
	if len(r.Viajes) != 0 || r.CursorSiguiente != nil || !strings.Contains(cuerpo, `"viajes":[]`) || !strings.Contains(cuerpo, `"cursor_siguiente":null`) {
		t.Fatalf("se esperaba flota vacía: %s", cuerpo)
	}
	if e.viajes.llamada.todos {
		t.Fatal("clientes sin ids nunca se lee como todos")
	}
}

func TestFlotaFiltraPorClientes(t *testing.T) {
	e := nuevaFlota(3, posFlotaFalso{}, nil)
	otro := uuid.NewString()
	e.viajes.todos[1].ClienteID = otro
	r, _ := e.ok(t, url.Values{"alcance": {"clientes"}, "cliente_id": {clienteUno, strings.ToUpper(clienteUno)}})
	if len(r.Viajes) != 2 || r.Viajes[0].ViajeId.String() != idN(1) || r.Viajes[1].ViajeId.String() != idN(3) {
		t.Fatalf("filtro por cliente: %+v", r.Viajes)
	}
	if len(e.viajes.llamada.clientes) != 1 || e.viajes.llamada.todos {
		t.Fatalf("un cliente_id repetido cuenta una vez y no es «todos»: %+v", e.viajes.llamada)
	}
	if r, _ := e.ok(t, todosQ()); len(r.Viajes) != 3 {
		t.Fatalf("todos: %d viajes", len(r.Viajes))
	}
}

func TestFlotaPaginacion(t *testing.T) {
	casos := []struct {
		n          int
		primera    int
		hayCursor  bool
		segundaPag int
	}{
		{0, 0, false, 0},
		{1, 1, false, 0},
		{paginaFlota - 1, paginaFlota - 1, false, 0},
		{paginaFlota, paginaFlota, false, 0}, // última página exacta de 200: sin cursor ni página vacía
		{paginaFlota + 1, paginaFlota, true, 1},
		{2*paginaFlota + 5, paginaFlota, true, paginaFlota},
	}
	for _, c := range casos {
		t.Run(fmt.Sprint(c.n), func(t *testing.T) {
			e := nuevaFlota(c.n, posFlotaFalso{}, nil)
			r, cuerpo := e.ok(t, todosQ())
			if e.viajes.llamada.limite != paginaFlota+1 {
				t.Fatalf("debe leer %d, leyó %d", paginaFlota+1, e.viajes.llamada.limite)
			}
			if len(r.Viajes) != c.primera || (r.CursorSiguiente != nil) != c.hayCursor {
				t.Fatalf("n=%d: %d viajes, cursor=%v", c.n, len(r.Viajes), r.CursorSiguiente)
			}
			if !c.hayCursor {
				if !strings.Contains(cuerpo, `"cursor_siguiente":null`) {
					t.Fatalf("falta cursor_siguiente null: %s", cuerpo[:min(len(cuerpo), 200)])
				}
				return
			}
			// El cursor codifica el ÚLTIMO devuelto y la siguiente página sigue sin huecos ni repetidos.
			q := todosQ()
			q.Set("cursor", *r.CursorSiguiente)
			r2, _ := e.ok(t, q)
			if e.viajes.llamada.despues != idN(paginaFlota) {
				t.Fatalf("despues = %q, se esperaba el viaje %d", e.viajes.llamada.despues, paginaFlota)
			}
			if len(r2.Viajes) != c.segundaPag || r2.Viajes[0].ViajeId.String() != idN(paginaFlota+1) {
				t.Fatalf("segunda página: %d viajes, primero %v", len(r2.Viajes), r2.Viajes[0].ViajeId)
			}
		})
	}
}

func TestFlotaConservaElOrdenAunqueLasLecturasTerminenRevueltas(t *testing.T) {
	pos := posFlotaFalso{retardo: func(id uuid.UUID) time.Duration {
		if id.String() == idN(1) {
			return 30 * time.Millisecond
		}
		return 0
	}}
	e := nuevaFlota(20, pos, nil)
	r, _ := e.ok(t, todosQ())
	for i, v := range r.Viajes {
		if v.ViajeId.String() != idN(i+1) {
			t.Fatalf("posición %d: %v", i, v.ViajeId)
		}
	}
}

func TestFlotaViajeSinPosicionesSaleVacio(t *testing.T) {
	e := nuevaFlota(1, posFlotaFalso{}, nil) // Listar devuelve Posiciones nil
	r, cuerpo := e.ok(t, todosQ())
	if len(r.Viajes) != 1 || !strings.Contains(cuerpo, `"posiciones":[]`) || r.Viajes[0].Estado != "EN_TRANSITO" || r.Viajes[0].CanalAfectado {
		t.Fatalf("viaje sin posiciones: %s", cuerpo)
	}
}

func TestFlotaCanalUnaVezYPorViaje(t *testing.T) {
	desde := time.Date(2026, 12, 22, 17, 55, 0, 0, time.UTC)
	casos := []struct {
		nombre    string
		afectados afectadosFalso
		estado    EstadoCanal
		canal     string // "" = ausente
		llamadas  int32
	}{
		{"ninguno afectado: se omite y no se consulta", nil, EstadoCanal{Caido: true, Desde: desde}, "", 0},
		{"afectado y sano", afectadosFalso{idN(2): true}, EstadoCanal{}, "normal", 1},
		{"varios afectados y caído: una sola consulta", afectadosFalso{idN(1): true, idN(3): true}, EstadoCanal{Caido: true, Desde: desde}, "caido", 1},
		{"afectado pero sin ciclo: sin información", afectadosFalso{idN(1): true}, EstadoCanal{SinCiclo: true}, "", 1},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			e := nuevaFlota(3, posFlotaFalso{}, c.afectados)
			e.canal.e = c.estado
			r, _ := e.ok(t, todosQ())
			if (c.canal == "") != (r.Canal == nil) || (r.Canal != nil && string(r.Canal.Estado) != c.canal) {
				t.Fatalf("canal = %+v, se esperaba %q", r.Canal, c.canal)
			}
			if c.canal == "caido" && (r.Canal.Desde == nil || !r.Canal.Desde.Equal(desde)) {
				t.Fatalf("caído sin desde: %+v", r.Canal)
			}
			if c.canal == "normal" && r.Canal.Desde != nil {
				t.Fatal("normal no lleva desde")
			}
			if got := e.canal.veces.Load(); got != c.llamadas {
				t.Fatalf("consultas al canal = %d, se esperaba %d", got, c.llamadas)
			}
			for _, v := range r.Viajes {
				if v.CanalAfectado != c.afectados[v.ViajeId.String()] {
					t.Fatalf("canal_afectado de %v = %v", v.ViajeId, v.CanalAfectado)
				}
			}
		})
	}
}

func TestFlotaGeneradoEnEsElCorteAlFinal(t *testing.T) {
	e := nuevaFlota(1, posFlotaFalso{}, nil)
	if r, _ := e.ok(t, todosQ()); !r.GeneradoEn.Equal(relojFlota) {
		t.Fatalf("generado_en = %v", r.GeneradoEn)
	}
}

func TestFlotaAudienciaYRol(t *testing.T) {
	e := nuevaFlota(1, posFlotaFalso{}, nil)
	casos := map[string]int{
		"": 401, tokenOK: 200,
		tokenCli: 403, tokenAjeno: 403, tokenReaccion: 403, tokenCotiz: 403, tokenEjec: 403,
		tokenNuevoRol: 403, tokenRolListaAudCliente: 403, tokenOtra: 403,
	}
	for tok, want := range casos {
		if w := e.pedir(tok, todosQ()); w.Code != want {
			t.Errorf("token %q: status = %d, se esperaba %d", tok, w.Code, want)
		}
	}
	// La autorización va antes que la validación: sin facultad no se revela qué es válido.
	if w := e.pedir(tokenCli, url.Values{}); w.Code != 403 {
		t.Fatalf("cliente con consulta inválida: %d", w.Code)
	}
}

// La ruta nunca queda abierta: sin autenticador no se monta, y con autenticador
// exige JWT. Que no esté en el gateway público lo impone la infraestructura (ver README).
func TestFlotaRutaSoloConAutenticador(t *testing.T) {
	mux := http.NewServeMux()
	nuevaLecturaFlota(&viajesFlotaFalso{}, posFlotaFalso{}, afectadosFalso{}, &canalContado{}, RelojFunc(time.Now), nil).Routes(mux, nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/flota/estado-vivo?alcance=todos", nil))
	if w.Code != 404 {
		t.Fatalf("sin autenticador: status = %d, se esperaba 404 (no montada)", w.Code)
	}
	for _, metodo := range []string{http.MethodPost, http.MethodDelete} {
		e := nuevaFlota(1, posFlotaFalso{}, nil)
		r := httptest.NewRequest(metodo, "/api/v1/flota/estado-vivo?alcance=todos", nil)
		r.Header.Set("Authorization", "Bearer "+tokenOK)
		w := httptest.NewRecorder()
		e.h.ServeHTTP(w, r)
		if w.Code != 405 {
			t.Fatalf("%s: status = %d", metodo, w.Code)
		}
	}
}

func TestFlotaNoExponeIdentificadoresDelProveedor(t *testing.T) {
	p := posicion(1, nil, nil)
	pu := procclient.PosicionUnidad{UnidadId: uuid.MustParse(unidad1), Lat: p.Lat, Lon: p.Lon, Direccion: strptr(direccionSecreta)}
	e := nuevaFlota(1, posFlotaFalso{porViaje: map[string][]procclient.PosicionUnidad{idN(1): {pu}}}, nil)
	_, cuerpo := e.ok(t, todosQ())
	if !strings.Contains(cuerpo, direccionSecreta) {
		t.Fatalf("la audiencia Interna sí recibe la dirección: %s", cuerpo)
	}
	for _, prohibido := range []string{"vehicle_id", "gps_id", "payload", "movimiento"} {
		if strings.Contains(cuerpo, prohibido) {
			t.Fatalf("la respuesta expone %q: %s", prohibido, cuerpo)
		}
	}
}

// viajeFallaTrasLeerOtro hace fallar el viaje `falla` cuando el otro ya completó
// la lectura de su unidad en curso, para que haya posiciones leídas al fallar.
type viajeFallaTrasLeerOtro struct {
	viajesFalso
	falla string
	leido chan struct{}
	una   sync.Once
}

func (f *viajeFallaTrasLeerOtro) Viaje(ctx context.Context, id string) (UnidadViaje, error) {
	if id == f.falla {
		select {
		case <-f.leido:
		case <-time.After(2 * time.Second):
		}
		return UnidadViaje{}, errors.New("enlace roto")
	}
	return f.viajesFalso.Viaje(ctx, id)
}

func (f *viajeFallaTrasLeerOtro) ViajeEnCurso(ctx context.Context, unidad string) (UnidadViaje, bool, error) {
	v, ok, err := f.viajesFalso.ViajeEnCurso(ctx, unidad)
	f.una.Do(func() { close(f.leido) }) // tras esto la posición vigente se lee enseguida
	return v, ok, err
}

// El log de posiciones de verdad: la flota lee con la Lectura real, así que las
// posiciones (con dirección) pasan por el código de producción y por su logger.
// Camino feliz con el log en Debug, y falla a mitad de la página con posiciones
// ya leídas: el log registra la falla, pero nunca la dirección ni las posiciones.
func TestFlotaDireccionNuncaVaAlLog(t *testing.T) {
	const v1, v2 = "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"
	pos := Posicion{ViajeID: strptr(v1)}
	pos.PosicionNormalizada.Direccion = strptr(direccionSecreta)
	armar := func(viajes lectorViajes, logs *bytes.Buffer) http.Handler {
		log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		lec := nuevaLectura(viajes, posicionesFalso{unidad1: pos}, new(atomic.Uint64), log)
		fv := &viajesFlotaFalso{todos: []UnidadViaje{
			{ViajeID: v1, ClienteID: clienteUno, Estado: "EN_TRANSITO"},
			{ViajeID: v2, ClienteID: clienteUno, Estado: "EN_TRANSITO"},
		}}
		mux := http.NewServeMux()
		nuevaLecturaFlota(fv, lec, afectadosFalso{}, &canalContado{}, RelojFunc(func() time.Time { return relojFlota }), log).Routes(mux, autenticadorFalso{})
		return mux
	}
	pedir := func(h http.Handler) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/flota/estado-vivo?alcance=todos", nil)
		r.Header.Set("Authorization", "Bearer "+tokenOK)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	enCurso := func(id string) UnidadViaje {
		return UnidadViaje{ViajeID: id, ClienteID: clienteUno, Estado: "EN_TRANSITO", UnidadesIDs: []string{unidad1}}
	}

	var logsOK bytes.Buffer
	w := pedir(armar(viajesFalso{
		viajes:  map[string]UnidadViaje{v1: enCurso(v1), v2: {ViajeID: v2, ClienteID: clienteUno, Estado: "EN_TRANSITO"}},
		enCurso: map[string]UnidadViaje{unidad1: enCurso(v1)},
	}, &logsOK))
	if w.Code != 200 || !strings.Contains(w.Body.String(), direccionSecreta) {
		t.Fatalf("control: la respuesta sí lleva la dirección (es lo que se pide): %d %s", w.Code, w.Body)
	}
	if strings.Contains(logsOK.String(), direccionSecreta) {
		t.Fatalf("la dirección llegó al log del camino feliz: %s", logsOK.String())
	}

	// El viaje 2 falla en cuanto se leyó ya el viaje 1 (con su posición y dirección).
	var logsFalla bytes.Buffer
	w = pedir(armar(&viajeFallaTrasLeerOtro{
		viajesFalso: viajesFalso{
			viajes:  map[string]UnidadViaje{v1: enCurso(v1), v2: enCurso(v2)},
			enCurso: map[string]UnidadViaje{unidad1: enCurso(v1)},
		},
		falla: v2, leido: make(chan struct{}),
	}, &logsFalla))
	if w.Code != 500 || strings.Contains(w.Body.String(), direccionSecreta) || strings.Contains(w.Body.String(), "enlace roto") {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if !strings.Contains(logsFalla.String(), "enlace roto") {
		t.Fatalf("la falla debe quedar en el log: %q", logsFalla.String())
	}
	if strings.Contains(logsFalla.String(), direccionSecreta) {
		t.Fatalf("la dirección llegó al log de la falla: %s", logsFalla.String())
	}
}

func TestFlotaFallaDeLaBaseEs500Generico(t *testing.T) {
	e := nuevaFlota(1, posFlotaFalso{}, nil)
	e.viajes.err = errors.New("conexión rota")
	w := e.pedir(tokenOK, todosQ())
	if w.Code != 500 || strings.Contains(w.Body.String(), "conexión") {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// alcance=todos solo lo piden los roles que bff trata como globales. Los demás
// roles de posiciones reciben 403 sin que la petición llegue a la base, y
// conservan alcance=clientes (que bff acota y este servicio no puede verificar).
func TestFlotaAlcanceTodosSoloRolesGlobales(t *testing.T) {
	roles := map[string]int{
		"administrador": 200, "jefe_operativo": 200,
		"monitorista": 403, "supervisor": 403, "coordinador": 403,
		"reaccion": 403, "ejecutivo": 403, "rol_nuevo": 403,
	}
	for rol, esperado := range roles {
		t.Run(rol, func(t *testing.T) {
			tok := "rol-interno:" + rol
			e := nuevaFlota(2, posFlotaFalso{}, nil)
			w := e.pedir(tok, todosQ())
			if w.Code != esperado {
				t.Fatalf("todos: status = %d, se esperaba %d: %s", w.Code, esperado, w.Body)
			}
			if esperado == 403 {
				if e.viajes.llamada.limite != 0 {
					t.Fatal("un 403 no debe llegar a la base")
				}
				// Ni con alcance repetido ni con parámetros inválidos se evade ni se revela validación.
				for _, q := range []url.Values{
					{"alcance": {"todos", "clientes"}},
					{"alcance": {"todos"}, "cliente_id": {"no-uuid"}, "cursor": {"!!!"}},
				} {
					if w := e.pedir(tok, q); w.Code != 403 {
						t.Fatalf("%v: status = %d, se esperaba 403", q, w.Code)
					}
				}
			}
			// alcance=clientes sigue abierto a los roles de posiciones.
			if rol != "reaccion" && rol != "ejecutivo" && rol != "rol_nuevo" {
				q := url.Values{"alcance": {"clientes"}, "cliente_id": {clienteUno}}
				if w := e.pedir(tok, q); w.Code != 200 {
					t.Fatalf("clientes: status = %d: %s", w.Code, w.Body)
				}
			}
		})
	}
}

// Datos corruptos de la proyección: el viaje se omite, el resto de la página
// sale, y el log (Error) lleva solo contadores, nunca ids ni datos del viaje.
func TestFlotaIdCorruptoSeOmiteSinTumbarLaPagina(t *testing.T) {
	e := nuevaFlota(6, posFlotaFalso{}, nil)
	sinGuiones := strings.ReplaceAll(idN(2), "-", "") // UUID válido pero no canónico
	e.viajes.todos[1].ViajeID = sinGuiones            // viaje_id no canónico
	e.viajes.todos[2].ViajeID = "viaje-corrupto-42"   // viaje_id basura
	e.viajes.todos[3].ClienteID = "cliente-corrupto"  // cliente_id basura
	r, _ := e.ok(t, todosQ())
	var got []string
	for _, v := range r.Viajes {
		got = append(got, v.ViajeId.String())
	}
	if want := []string{idN(1), idN(5), idN(6)}; !slices.Equal(got, want) {
		t.Fatalf("viajes = %v, se esperaba %v", got, want)
	}
	log := e.logs.String()
	if !strings.Contains(log, `"level":"ERROR"`) || !strings.Contains(log, `"viaje_id_invalido":2`) || !strings.Contains(log, `"cliente_id_invalido":1`) {
		t.Fatalf("falta el Error con los contadores: %s", log)
	}
	for _, secreto := range []string{sinGuiones, "viaje-corrupto-42", "cliente-corrupto", idN(1), clienteUno} {
		if strings.Contains(log, secreto) {
			t.Fatalf("el log lleva %q: %s", secreto, log)
		}
	}
	// Sin corruptos no hay Error.
	e2 := nuevaFlota(2, posFlotaFalso{}, nil)
	e2.ok(t, todosQ())
	if strings.Contains(e2.logs.String(), "ERROR") {
		t.Fatalf("log con Error sin datos corruptos: %s", e2.logs.String())
	}
}

// El pánico original: el último viaje de la página llena (índice 199) con id
// corrupto. El cursor sale del último viaje válido, es válido, y las páginas
// juntas no pierden ni repiten ningún viaje válido.
func TestFlotaCursorConUltimoViajeCorrupto(t *testing.T) {
	e := nuevaFlota(202, posFlotaFalso{}, nil)
	e.viajes.todos[199].ViajeID = strings.ReplaceAll(idN(200), "-", "") // el 200.º de la página y el último
	p1, _ := e.ok(t, todosQ())
	if len(p1.Viajes) != 199 || p1.CursorSiguiente == nil {
		t.Fatalf("página 1: %d viajes, cursor %v", len(p1.Viajes), p1.CursorSiguiente)
	}
	if id, err := decodificarCursorFlota(*p1.CursorSiguiente); err != nil || id != idN(199) {
		t.Fatalf("el cursor debe ser el del último viaje válido: %q, %v", id, err)
	}
	q := todosQ()
	q.Set("cursor", *p1.CursorSiguiente)
	p2, _ := e.ok(t, q)
	var ids []string
	for _, v := range append(p1.Viajes, p2.Viajes...) {
		ids = append(ids, v.ViajeId.String())
	}
	var want []string
	for i := 1; i <= 202; i++ {
		if i != 200 {
			want = append(want, idN(i))
		}
	}
	if !slices.Equal(ids, want) || p2.CursorSiguiente != nil {
		t.Fatalf("páginas: %d viajes, cursor %v", len(ids), p2.CursorSiguiente)
	}
}

// Una página llena de ids corruptos no tiene último válido: 500 genérico, sin pánico ni ids.
func TestFlotaPaginaEnteraCorruptaEs500(t *testing.T) {
	e := nuevaFlota(201, posFlotaFalso{}, nil)
	for i := range e.viajes.todos {
		e.viajes.todos[i].ViajeID = "corrupto-" + idN(i)
	}
	w := e.pedir(tokenOK, todosQ())
	if w.Code != 500 || strings.Contains(w.Body.String(), "corrupto") {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

// `canal` ausente con viajes afectados es «sin información» (DEC-170 #17c), NO
// «normal»: sin ciclo de sondeo no hay evidencia y no se inventa ninguna.
func TestFlotaCanalAusenteNoEsNormal(t *testing.T) {
	e := nuevaFlota(2, posFlotaFalso{}, afectadosFalso{idN(1): true})
	e.canal.e = EstadoCanal{SinCiclo: true}
	r, cuerpo := e.ok(t, todosQ())
	if r.Canal != nil || strings.Contains(cuerpo, `"canal"`) || strings.Contains(cuerpo, "normal") {
		t.Fatalf("sin ciclo, canal debe estar ausente y no ser normal: %s", cuerpo)
	}
	if !r.Viajes[0].CanalAfectado {
		t.Fatal("el viaje sigue marcado como afectado: ausente + canal_afectado = sin información")
	}
	// Con ciclo y canal sano sí hay evidencia: normal explícito.
	e.canal.e = EstadoCanal{}
	if r, _ := e.ok(t, todosQ()); r.Canal == nil || r.Canal.Estado != procclient.EstadoCanalSenalNormal {
		t.Fatalf("con ciclo sano se esperaba normal: %+v", r.Canal)
	}
}
