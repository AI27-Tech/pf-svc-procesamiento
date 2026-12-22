package procesamiento_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
)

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
