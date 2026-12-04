package procesamiento

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

// enlacesFalsos devuelve una unidad fija; nil es "sin unidad en ese instante".
type enlacesFalsos struct {
	u   *string
	err error
}

func (f enlacesFalsos) Resolver(context.Context, string, string, time.Time) (*string, error) {
	return f.u, f.err
}

type viajesFalsos struct {
	v   UnidadViaje
	ok  bool
	err error
}

func (f viajesFalsos) ViajeEnCurso(context.Context, string) (UnidadViaje, bool, error) {
	return f.v, f.ok, f.err
}

type registroFalso struct {
	recibida  Posicion
	insertada bool
	err       error
	llamadas  int
}

func (f *registroFalso) RegistrarPosicion(_ context.Context, p Posicion) (bool, error) {
	f.llamadas++
	f.recibida = p
	return f.insertada, f.err
}

func texto(s string) *string { return &s }

var posicionPrueba = ingest.PosicionNormalizada{Fuente: "motive", Objeto: "unidad", VehicleID: "V-1", DedupKey: "k1"}

func TestAtribuidor(t *testing.T) {
	viaje := UnidadViaje{ViajeID: "viaje-1", ClienteID: "cliente-1"}

	casos := []struct {
		nombre       string
		enl          enlacesFalsos
		viajes       viajesFalsos
		quiere       Resultado
		unidad       *string
		viaje, clien *string
	}{
		{"sin unidad en ese instante", enlacesFalsos{}, viajesFalsos{}, Resultado{NoAtribuida: true}, nil, nil, nil},
		{"unidad sin viaje en curso", enlacesFalsos{u: texto("u-2")}, viajesFalsos{}, Resultado{SinViaje: true}, texto("u-2"), nil, nil},
		{"unidad con viaje", enlacesFalsos{u: texto("u-2")}, viajesFalsos{v: viaje, ok: true}, Resultado{}, texto("u-2"), texto("viaje-1"), texto("cliente-1")},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			reg := &registroFalso{insertada: true}
			got, err := (&Atribuidor{c.enl, c.viajes, reg}).Registrar(context.Background(), posicionPrueba)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.quiere {
				t.Fatalf("resultado %+v, quería %+v", got, c.quiere)
			}
			eq := func(a, b *string) bool { return (a == nil && b == nil) || (a != nil && b != nil && *a == *b) }
			if !eq(reg.recibida.UnidadID, c.unidad) || !eq(reg.recibida.ViajeID, c.viaje) || !eq(reg.recibida.ClienteID, c.clien) {
				t.Fatalf("atribución registrada incorrecta: %+v", reg.recibida)
			}
		})
	}
}

func TestAtribuidorDuplicadaYErrores(t *testing.T) {
	enl := enlacesFalsos{u: texto("u-1")}
	got, err := (&Atribuidor{enl, viajesFalsos{}, &registroFalso{insertada: false}}).Registrar(context.Background(), posicionPrueba)
	if err != nil || !got.Duplicada {
		t.Fatalf("quería duplicada sin error: %+v %v", got, err)
	}

	boom := errors.New("falla de base")
	for nombre, a := range map[string]*Atribuidor{
		"enlace":   {enlacesFalsos{err: boom}, viajesFalsos{}, &registroFalso{}},
		"viaje":    {enl, viajesFalsos{err: boom}, &registroFalso{}},
		"registro": {enl, viajesFalsos{}, &registroFalso{err: boom}},
	} {
		if _, err := a.Registrar(context.Background(), posicionPrueba); !errors.Is(err, boom) {
			t.Errorf("%s: quería propagar el error, obtuve %v", nombre, err)
		}
	}
	// Un error al resolver no debe registrar una posición a medias.
	reg := &registroFalso{}
	_, _ = (&Atribuidor{enl, viajesFalsos{err: boom}, reg}).Registrar(context.Background(), posicionPrueba)
	if reg.llamadas != 0 {
		t.Fatal("no debía registrar tras un error de resolución")
	}
}
