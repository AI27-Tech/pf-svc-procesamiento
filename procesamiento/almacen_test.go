package procesamiento

import (
	"context"
	"testing"
	"time"
)

func TestCorteDePurgaConRelojFijo(t *testing.T) {
	ahora := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	quiere := time.Date(2026, 9, 2, 12, 0, 0, 0, time.UTC)
	if got := corteDePurga(ahora); !got.Equal(quiere) {
		t.Fatalf("corteDePurga = %v, se esperaba %v", got, quiere)
	}
	if RetencionPosiciones != 90*24*time.Hour {
		t.Fatalf("la retención debe ser de 90 días, es %v", RetencionPosiciones)
	}
}

func TestPurgarPosicionesExigeReloj(t *testing.T) {
	a := NuevoAlmacen(nil, nil)
	if _, err := a.PurgarPosiciones(context.Background()); err == nil {
		t.Fatal("se esperaba error sin reloj configurado")
	}
}
