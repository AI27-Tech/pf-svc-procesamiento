package procesamiento

import (
	"regexp"
	"strings"
	"testing"

	"github.com/AI27-Tech/pf-svc-procesamiento/migrations"
)

// El índice parcial de viajes en curso solo sirve si su predicado coincide con
// la lista que escriben las consultas. Si cambia estadosEnCurso y no el índice,
// ViajeEnCurso y el detector vuelven a recorrer toda la proyección sin fallar en
// ninguna prueba de comportamiento; esta lo atrapa.
func TestIndiceEnCursoCoincideConEstadosEnCurso(t *testing.T) {
	sql, err := migrations.FS.ReadFile("procesamiento/0003_unidad_viaje.sql")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?s)unidad_viaje_en_curso_idx.*?WHERE estado IN \(([^)]*)\)`).FindSubmatch(sql)
	if m == nil {
		t.Fatal("0003_unidad_viaje.sql no declara unidad_viaje_en_curso_idx con WHERE estado IN (...)")
	}
	if got := strings.Join(strings.Fields(string(m[1])), " "); got != estadosEnCursoSQL {
		t.Fatalf("predicado del índice %q, estadosEnCursoSQL %q. Al cambiarlo, renombra el índice: "+
			"con IF NOT EXISTS una base que ya lo tiene conserva el predicado viejo", got, estadosEnCursoSQL)
	}
}

func TestListaSQLCitaYEscapa(t *testing.T) {
	if got := listaSQL([]string{"EN_TRANSITO", "o'neil"}); got != "'EN_TRANSITO', 'o''neil'" {
		t.Fatalf("listaSQL = %q", got)
	}
}
