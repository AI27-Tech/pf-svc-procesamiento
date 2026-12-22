package procesamiento_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

// Contra la base real: filtro por alcance, orden por viaje_id, solo viajes en
// curso, páginas de 200 sin página vacía, y posiciones y canal por viaje.
func TestFlotaDePuntaAPunta(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const (
		cliA = "0b1d9a3e-52a4-4f0b-8f3e-6c2f7a9d4b10"
		cliB = "1c2e0b4f-63b5-4c1c-9a4f-7d3a8b0e5c21"
		uMia = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
	)
	idv := func(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }
	sembrar := func(n int, cli, estado string, unidades ...string) {
		t.Helper()
		requiere(t, enviar(t, e, proy, "viaje.creado", fmt.Sprintf(
			`{"viaje_id":%q,"estado":"APROBADO","cliente_id":%q,"creado_en":"2026-12-03T09:00:00Z"}`, idv(n), cli)))
		ids, _ := json.Marshal(unidades)
		requiere(t, enviar(t, e, proy, "viaje.asignado", fmt.Sprintf(
			`{"viaje_id":%q,"unidades_ids":%s,"asignada_en":"2026-12-03T11:00:00Z"}`, idv(n), ids)))
		if estado != "ASIGNADO" {
			requiere(t, enviar(t, e, proy, "viaje.estado_cambiado", fmt.Sprintf(
				`{"viaje_id":%q,"a_estado":%q,"cambiado_en":"2026-12-03T20:00:00Z"}`, idv(n), estado)))
		}
	}
	// Se siembran desordenados: el orden sale de la consulta, no de la inserción.
	sembrar(3, cliA, "EN_TRANSITO", uMia)
	sembrar(1, cliB, "EN_EMBARQUE")
	sembrar(2, cliA, "ASIGNADO") // no en curso
	sembrar(4, cliA, "CERRADO")  // terminal
	sembrar(5, cliB, "EN_DESCARGA")
	enlazar(t, e, "100001", uMia)
	_, err := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proy).Registrar(e.ctx, normalizada(t, "100001", ahoraPrueba.Add(-time.Minute)))
	requiere(t, err)

	lec := procesamiento.NuevaLectura(proy, e.store, e.version, nil)
	canal := canalSano(t)
	lc := procesamiento.NuevaLecturaCanal(proy, e.store, canal, e.version, nil)
	flota := procesamiento.NuevaLecturaFlota(proy, lec, lc, canal,
		procesamiento.RelojFunc(func() time.Time { return ahoraPrueba }), nil)
	mux := http.NewServeMux()
	flota.Routes(mux, autenticadorInterno{})
	pedir := func(q url.Values) procclient.EstadoVivoFlota {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/api/v1/flota/estado-vivo?"+q.Encode(), nil)
		r.Header.Set("Authorization", "Bearer interno")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("status = %d: %s", w.Code, w.Body)
		}
		var res procclient.EstadoVivoFlota
		requiere(t, json.Unmarshal(w.Body.Bytes(), &res))
		return res
	}
	ids := func(r procclient.EstadoVivoFlota) []string {
		var out []string
		for _, v := range r.Viajes {
			out = append(out, v.ViajeId.String())
		}
		return out
	}

	if got := ids(pedir(url.Values{"alcance": {"todos"}})); !slices.Equal(got, []string{idv(1), idv(3), idv(5)}) {
		t.Fatalf("todos: %v", got)
	}
	if got := ids(pedir(url.Values{"alcance": {"clientes"}, "cliente_id": {cliA}})); !slices.Equal(got, []string{idv(3)}) {
		t.Fatalf("cliente A: %v", got)
	}
	if got := ids(pedir(url.Values{"alcance": {"clientes"}, "cliente_id": {cliA, cliB}})); !slices.Equal(got, []string{idv(1), idv(3), idv(5)}) {
		t.Fatalf("clientes A y B: %v", got)
	}
	if r := pedir(url.Values{"alcance": {"clientes"}}); len(r.Viajes) != 0 {
		t.Fatalf("clientes sin ids: %v", ids(r))
	}
	if r := pedir(url.Values{"alcance": {"clientes"}, "cliente_id": {"2d3f1c5a-74c6-4d2d-8b5a-8e4b9c1f6d32"}}); len(r.Viajes) != 0 {
		t.Fatalf("cliente sin viajes: %v", ids(r))
	}

	r := pedir(url.Values{"alcance": {"todos"}})
	for _, v := range r.Viajes {
		switch v.ViajeId.String() {
		case idv(3): // con GPS enlazado y una muestra
			if len(v.Posiciones) != 1 || v.Posiciones[0].UnidadId.String() != uMia || !v.CanalAfectado || v.ClienteId.String() != cliA || v.Estado != "EN_TRANSITO" {
				t.Fatalf("viaje 3: %+v", v)
			}
		default: // en curso sin unidades: aparece, vacío y sin aviso
			if v.Posiciones == nil || len(v.Posiciones) != 0 || v.CanalAfectado {
				t.Fatalf("viaje %v: %+v", v.ViajeId, v)
			}
		}
	}
	if r.Canal == nil || r.Canal.Estado != procclient.EstadoCanalSenalNormal {
		t.Fatalf("canal: %+v", r.Canal)
	}

	// La caché por viaje se invalida con la versión: un viaje que se cierra sale en la siguiente lectura.
	requiere(t, enviar(t, e, proy, "viaje.estado_cambiado",
		fmt.Sprintf(`{"viaje_id":%q,"a_estado":"CERRADO","cambiado_en":"2026-12-03T22:00:00Z"}`, idv(3))))
	if got := ids(pedir(url.Values{"alcance": {"todos"}})); !slices.Equal(got, []string{idv(1), idv(5)}) {
		t.Fatalf("tras cerrar el viaje 3: %v", got)
	}
}

// Páginas de 200: 201 viajes dan 200 + cursor y luego 1 sin cursor; 200 exactos
// no dan página vacía. Inserta directo en la proyección para no tardar.
func TestFlotaPaginasContraLaBase(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const cli = "0b1d9a3e-52a4-4f0b-8f3e-6c2f7a9d4b10"
	insertar := func(desde, hasta int) {
		for i := desde; i <= hasta; i++ {
			if _, err := e.pool.Exec(e.ctx, `INSERT INTO procesamiento.unidad_viaje (viaje_id, cliente_id, estado, creado_en, estado_en)
				VALUES ($1, $2, 'EN_TRANSITO', now(), now())`, fmt.Sprintf("00000000-0000-4000-8000-%012d", i), cli); err != nil {
				t.Fatal(err)
			}
		}
	}
	canal := canalSano(t)
	flota := procesamiento.NuevaLecturaFlota(proy, procesamiento.NuevaLectura(proy, e.store, e.version, nil),
		procesamiento.NuevaLecturaCanal(proy, e.store, canal, e.version, nil), canal,
		procesamiento.RelojFunc(func() time.Time { return ahoraPrueba }), nil)
	mux := http.NewServeMux()
	flota.Routes(mux, autenticadorInterno{})
	pedir := func(cursor string) procclient.EstadoVivoFlota {
		t.Helper()
		q := url.Values{"alcance": {"todos"}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		r := httptest.NewRequest(http.MethodGet, "/api/v1/flota/estado-vivo?"+q.Encode(), nil)
		r.Header.Set("Authorization", "Bearer interno")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("status = %d: %s", w.Code, w.Body)
		}
		var res procclient.EstadoVivoFlota
		requiere(t, json.Unmarshal(w.Body.Bytes(), &res))
		return res
	}

	insertar(1, 200)
	if r := pedir(""); len(r.Viajes) != 200 || r.CursorSiguiente != nil {
		t.Fatalf("200 exactos: %d viajes, cursor %v", len(r.Viajes), r.CursorSiguiente)
	}
	insertar(201, 201)
	p1 := pedir("")
	if len(p1.Viajes) != 200 || p1.CursorSiguiente == nil {
		t.Fatalf("201: primera página %d, cursor %v", len(p1.Viajes), p1.CursorSiguiente)
	}
	p2 := pedir(*p1.CursorSiguiente)
	if len(p2.Viajes) != 1 || p2.CursorSiguiente != nil || p2.Viajes[0].ViajeId.String() != "00000000-0000-4000-8000-000000000201" {
		t.Fatalf("201: segunda página %+v", p2)
	}
}

// canalSano es el canal real tras un ciclo de sondeo exitoso.
func canalSano(t *testing.T) *procesamiento.Canal {
	t.Helper()
	sondeo := sondeoEn(ahoraPrueba)
	sondeo.FijarFallo(false) // hubo un ciclo y salió bien
	c, err := procesamiento.NuevoCanal(sondeo, procesamiento.RelojFunc(func() time.Time { return ahoraPrueba }), nil)
	requiere(t, err)
	return c
}

// Con viajes en curso presentes en la base: lista de clientes vacía (o nula) no
// devuelve nada, nunca se lee como «todos»; `todos` sí devuelve todo; un cliente
// sin viajes, nada.
func TestViajesEnCursoListaVaciaNoEsTodos(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const cli = "0b1d9a3e-52a4-4f0b-8f3e-6c2f7a9d4b10"
	for _, id := range []string{"00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"} {
		if _, err := e.pool.Exec(e.ctx, `INSERT INTO procesamiento.unidad_viaje (viaje_id, cliente_id, estado, creado_en, estado_en)
			VALUES ($1, $2, 'EN_TRANSITO', now(), now())`, id, cli); err != nil {
			t.Fatal(err)
		}
	}
	casos := []struct {
		nombre   string
		todos    bool
		clientes []string
		quiere   int
	}{
		{"clientes nil", false, nil, 0},
		{"clientes vacío", false, []string{}, 0},
		{"todos", true, nil, 2},
		{"todos ignora clientes", true, []string{"2d3f1c5a-74c6-4d2d-8b5a-8e4b9c1f6d32"}, 2},
		{"el cliente", false, []string{cli}, 2},
		{"otro cliente", false, []string{"2d3f1c5a-74c6-4d2d-8b5a-8e4b9c1f6d32"}, 0},
	}
	for _, c := range casos {
		vs, err := proy.ViajesEnCurso(e.ctx, c.todos, c.clientes, "", 10)
		if err != nil || len(vs) != c.quiere {
			t.Errorf("%s: %d viajes, %v; se esperaban %d", c.nombre, len(vs), err, c.quiere)
		}
	}
}

// Orden y keyset con ids que mezclan dígitos y letras (a..f), con la colación
// por defecto de la base y con la columna forzada a ICU: el orden es el binario
// en ambas, por eso la consulta no necesita COLLATE "C" (ver ViajesEnCurso).
func TestViajesEnCursoOrdenIndependienteDeLaColacion(t *testing.T) {
	ids := []string{
		"0a000000-0000-4000-8000-00000000000a", "00000000-0000-4000-8000-0000000000a0",
		"a0000000-0000-4000-8000-000000000000", "9f000000-0000-4000-8000-00000000000f",
		"b0000000-0000-4000-8000-000000000001", "0f000000-0000-4000-8000-0000000000f0",
		"f0000000-0000-4000-8000-00000000000b", "0000000a-0000-4000-8000-000000000000",
		"0000000f-0000-4000-8000-000000000000", "00000000-a000-4000-8000-000000000000",
		"00000000-0000-4a00-8000-000000000000", "00000000-0000-4000-8000-00000000000b",
	}
	esperado := slices.Clone(ids)
	slices.Sort(esperado) // orden binario del texto

	for _, colacion := range []string{"", "und-x-icu"} {
		t.Run("colacion="+colacion, func(t *testing.T) {
			e := preparar(t)
			if colacion != "" {
				if _, err := e.admin.Exec(e.ctx, `ALTER TABLE procesamiento.unidad_viaje ALTER COLUMN viaje_id TYPE text COLLATE "`+colacion+`"`); err != nil {
					t.Skipf("colación %s no disponible: %v", colacion, err)
				}
			}
			proy := proyeccion(e)
			for _, id := range ids {
				if _, err := e.pool.Exec(e.ctx, `INSERT INTO procesamiento.unidad_viaje (viaje_id, cliente_id, estado, creado_en, estado_en)
					VALUES ($1, '0b1d9a3e-52a4-4f0b-8f3e-6c2f7a9d4b10', 'EN_TRANSITO', now(), now())`, id); err != nil {
					t.Fatal(err)
				}
			}
			// Se recorre de 3 en 3 con el keyset: sin repetir ni saltar, en orden binario.
			var got []string
			despues := ""
			for {
				vs, err := proy.ViajesEnCurso(e.ctx, true, nil, despues, 3)
				requiere(t, err)
				for _, v := range vs {
					got = append(got, v.ViajeID)
				}
				if len(vs) < 3 {
					break
				}
				despues = vs[len(vs)-1].ViajeID
			}
			if !slices.Equal(got, esperado) {
				t.Fatalf("orden = %v\nesperado = %v", got, esperado)
			}
		})
	}
}

// Contra la base real: viajes con id corrupto en la proyección (no canónico o
// no UUID) se omiten, la página sale con el resto, y el cursor sigue siendo
// válido hasta el final. Sin pánico.
func TestFlotaIdsCorruptosContraLaBase(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	const cli = "0b1d9a3e-52a4-4f0b-8f3e-6c2f7a9d4b10"
	idv := func(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }
	insertar := func(id, cliente string) {
		t.Helper()
		if _, err := e.pool.Exec(e.ctx, `INSERT INTO procesamiento.unidad_viaje (viaje_id, cliente_id, estado, creado_en, estado_en)
			VALUES ($1, $2, 'EN_TRANSITO', now(), now())`, id, cliente); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 202; i++ {
		switch i {
		case 200: // el último de la página llena: el caso que antes entraba en pánico
			insertar("00000000000040008000000000000200", cli)
		case 7:
			insertar("no-es-uuid", cli)
		case 8:
			insertar(idv(8), "cliente-corrupto")
		default:
			insertar(idv(i), cli)
		}
	}
	canal := canalSano(t)
	flota := procesamiento.NuevaLecturaFlota(proy, procesamiento.NuevaLectura(proy, e.store, e.version, nil),
		procesamiento.NuevaLecturaCanal(proy, e.store, canal, e.version, nil), canal,
		procesamiento.RelojFunc(func() time.Time { return ahoraPrueba }), nil)
	mux := http.NewServeMux()
	flota.Routes(mux, autenticadorInterno{})
	pedir := func(cursor string) procclient.EstadoVivoFlota {
		t.Helper()
		q := url.Values{"alcance": {"todos"}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		r := httptest.NewRequest(http.MethodGet, "/api/v1/flota/estado-vivo?"+q.Encode(), nil)
		r.Header.Set("Authorization", "Bearer interno")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("status = %d: %s", w.Code, w.Body)
		}
		var res procclient.EstadoVivoFlota
		requiere(t, json.Unmarshal(w.Body.Bytes(), &res))
		return res
	}
	var got []string
	cursor := ""
	for pagina := 0; pagina < 5; pagina++ {
		r := pedir(cursor)
		for _, v := range r.Viajes {
			got = append(got, v.ViajeId.String())
		}
		if r.CursorSiguiente == nil {
			break
		}
		cursor = *r.CursorSiguiente
	}
	var want []string
	for i := 1; i <= 202; i++ {
		if i != 7 && i != 8 && i != 200 {
			want = append(want, idv(i))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%d viajes, se esperaban %d", len(got), len(want))
	}
}
