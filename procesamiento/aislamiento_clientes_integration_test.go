package procesamiento_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	procclient "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/procesamiento"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

// Cota de privacidad entre clientes (DEC-165 #4 más una cota entre clientes): la
// audiencia Cliente no ve una posición tomada durante el servicio de OTRO
// cliente. Todos los datos son sintéticos.

const (
	vA = "aaaaaaaa-0000-4000-8000-00000000000a" // servicio anterior
	vB = "bbbbbbbb-0000-4000-8000-00000000000b" // servicio de hoy
	uA = "cccccccc-0000-4000-8000-0000000000a1"
	uB = "cccccccc-0000-4000-8000-0000000000b1"
)

func dia(d, hh, mm int) time.Time {
	return time.Date(2026, 11, d, hh, mm, 0, 0, time.UTC)
}

// viajeDe siembra un viaje con cliente, marcas y estado explícitos. cambio es el
// instante del último estado (estado_en); con ASIGNADO no se emite cambio.
func viajeDe(t *testing.T, e *entorno, p *procesamiento.ProyeccionAsignacion, id, cliente, estado string, asignada, cambio time.Time, unidades ...string) {
	t.Helper()
	requiere(t, enviar(t, e, p, "viaje.creado",
		fmt.Sprintf(`{"viaje_id":%q,"estado":"APROBADO","cliente_id":%q,"creado_en":%q}`, id, cliente, asignada.Add(-time.Hour).Format(time.RFC3339))))
	ids, _ := json.Marshal(unidades)
	requiere(t, enviar(t, e, p, "viaje.asignado",
		fmt.Sprintf(`{"viaje_id":%q,"unidades_ids":%s,"asignada_en":%q}`, id, ids, asignada.Format(time.RFC3339))))
	if estado != "ASIGNADO" {
		requiere(t, enviar(t, e, p, "viaje.estado_cambiado",
			fmt.Sprintf(`{"viaje_id":%q,"a_estado":%q,"cambiado_en":%q}`, id, estado, cambio.Format(time.RFC3339))))
	}
}

// leerPosiciones pide GET /viajes/{id}/posiciones con el token y devuelve las unidades.
func leerPosiciones(t *testing.T, e *entorno, viajeID, token string) []string {
	t.Helper()
	mux := http.NewServeMux()
	procesamiento.NuevaLectura(proyeccion(e), e.store, e.version, nil).Routes(mux, autenticadorInterno{})
	r := httptest.NewRequest(http.MethodGet, "/api/v1/viajes/"+viajeID+"/posiciones", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("status = %d: %s", w.Code, w.Body)
	}
	var res procclient.PosicionesViaje
	requiere(t, json.Unmarshal(w.Body.Bytes(), &res))
	salida := []string{}
	for _, p := range res.Posiciones {
		salida = append(salida, p.UnidadId.String())
	}
	return salida
}

func registrarEstacionada(t *testing.T, e *entorno, vehicle string, located time.Time) {
	t.Helper()
	at := procesamiento.NuevoAtribuidor(e.store, enlaces(e), proyeccion(e))
	_, err := at.Registrar(e.ctx, muestraEstacionada(t, vehicle, located))
	requiere(t, err)
}

// El caso del revisor por la ruta HTTP de Cliente: la unidad uA sirvió al
// cliente cx y quedó con la muestra estacionada en su viaje; el vehículo pasa a
// uB, que hoy sirve a cy. cy no la ve; el panel (Interna) sí.
func TestClienteNoVeLaMuestraDelServicioDeOtroCliente(t *testing.T) {
	e := preparar(t)
	proy := proyeccion(e)
	en := enlaces(e)
	abierto(t, e, en, "e-m1", "m1", "veh-m1", dia(29, 12, 0))
	estado(t, e, en, uA, "veh-m1", dia(29, 12, 0))
	viajeDe(t, e, proy, vA, "cx", "CERRADO", dia(29, 13, 0), dia(30, 18, 0), uA)
	registrarEstacionada(t, e, "m1", dia(30, 12, 0)) // durante el viaje de cx
	// El vehículo pasa a uB, que hoy sirve a cy.
	estado(t, e, en, uA, "veh-otro", dia(30, 20, 0))
	estado(t, e, en, uB, "veh-m1", dia(30, 20, 0))
	viajeDe(t, e, proy, vB, "cy", "EN_EMBARQUE", dia(30, 21, 0), dia(30, 22, 0), uB)
	registrarEstacionada(t, e, "m1", dia(30, 12, 0)) // el polling la repite y repone uB

	if got := leerPosiciones(t, e, vB, "cliente:cy"); len(got) != 0 {
		t.Fatalf("cy vio la muestra tomada en el viaje de cx: %v", got)
	}
	if got := leerPosiciones(t, e, vB, "interno"); len(got) != 1 || got[0] != uB {
		t.Fatalf("el panel debía ver la posición de uB: %v", got)
	}
}

// Ventana y bordes sobre una misma unidad: el viaje de otro cliente cubre
// [asignada_en, estado_en) si terminó, o [asignada_en, ∞) si sigue en curso.
func TestVentanaDeOtroClienteBordes(t *testing.T) {
	asig, fin := dia(30, 10, 0), dia(30, 18, 0)
	casos := []struct {
		nombre   string
		estado   string // estado del viaje anterior
		clienteA string
		located  time.Time
		visible  bool
		traspaso bool // el vehículo pasa de uA (servicio anterior) a uB (servicio de hoy)
	}{
		{"sin servicio previo", "", "", dia(30, 12, 0), true, false},
		{"otro cliente, dentro", "CERRADO", "cx", dia(30, 12, 0), false, false},
		{"mismo cliente, dentro (Estacionado desde…)", "CERRADO", "cy", dia(30, 12, 0), true, false},
		{"otro cliente, justo en asignada_en (inclusivo)", "CERRADO", "cx", asig, false, false},
		{"otro cliente, un minuto antes del inicio", "CERRADO", "cx", asig.Add(-time.Minute), true, false},
		{"otro cliente, un minuto antes del fin", "CERRADO", "cx", fin.Add(-time.Minute), false, false},
		{"otro cliente, justo en estado_en (exclusivo)", "CERRADO", "cx", fin, true, false},
		{"otro cliente, cancelado: cuenta hasta su estado_en", "CANCELADO_POR_CLIENTE", "cx", dia(30, 12, 0), false, false},
		{"otro cliente sigue en curso: ventana abierta", "EN_TRANSITO", "cx", dia(30, 19, 0), false, true},
		{"otro cliente en curso, muestra antes de asignada_en", "EN_TRANSITO", "cx", asig.Add(-time.Minute), true, true},
		{"traspaso de unidad, durante el viaje de otro cliente", "CERRADO", "cx", dia(30, 12, 0), false, true},
		{"traspaso de unidad, mismo cliente", "CERRADO", "cy", dia(30, 12, 0), true, true},
		{"traspaso de unidad, después del viaje anterior", "CERRADO", "cx", fin.Add(time.Minute), true, true},
		{"otro cliente asignado sin salir: no hay servicio", "ASIGNADO", "cx", dia(30, 12, 0), true, false},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			e := preparar(t)
			proy := proyeccion(e)
			enlazar(t, e, "m-park", uA) // desde hace 48 h respecto de ahoraPrueba
			if c.estado != "" {
				viajeDe(t, e, proy, vA, c.clienteA, c.estado, asig, fin, uA)
			}
			registrarEstacionada(t, e, "m-park", c.located)
			uHoy := uA
			if c.traspaso {
				uHoy = uB
				estado(t, e, enlaces(e), uA, "veh-otro", dia(30, 20, 0))
				estado(t, e, enlaces(e), uB, "veh-m-park", dia(30, 20, 0))
			}
			viajeDe(t, e, proy, vB, "cy", "EN_EMBARQUE", dia(30, 23, 0), dia(30, 23, 30), uHoy)
			registrarEstacionada(t, e, "m-park", c.located) // el polling la repite

			if got := leerPosiciones(t, e, vB, "cliente:cy"); (len(got) == 1) != c.visible {
				t.Fatalf("cliente: visible=%v, quería %v (%v)", len(got) == 1, c.visible, got)
			}
			if got := leerPosiciones(t, e, vB, "interno"); len(got) != 1 {
				t.Fatalf("Interna nunca se filtra: %v", got)
			}
		})
	}
}
