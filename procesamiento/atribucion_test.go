package procesamiento

import (
	"context"
	"errors"
	"testing"
	"time"

	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

type dispositivosFalsos struct {
	d   DispositivoGPS
	err error
}

func (f dispositivosFalsos) Dispositivo(context.Context, string, string) (DispositivoGPS, error) {
	return f.d, f.err
}

// enlacesFalsos devuelve una resolución fija; el cero es "sin ningún enlace".
type enlacesFalsos struct {
	r   Resolucion
	err error
}

func (f enlacesFalsos) Resolver(context.Context, string, string, time.Time) (Resolucion, error) {
	return f.r, f.err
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
	noEncontrado := platformerrors.NewNoEncontrado("sin dispositivo")
	viaje := UnidadViaje{ViajeID: "viaje-1", ClienteID: "cliente-1"}

	casos := []struct {
		nombre       string
		enl          enlacesFalsos
		disp         dispositivosFalsos
		viajes       viajesFalsos
		quiere       Resultado
		unidad       *string
		viaje, clien *string
	}{
		{"sin dispositivo", enlacesFalsos{}, dispositivosFalsos{err: noEncontrado}, viajesFalsos{}, Resultado{NoAtribuida: true}, nil, nil, nil},
		{"dispositivo sin unidad", enlacesFalsos{}, dispositivosFalsos{d: DispositivoGPS{GPSID: texto("gps-1")}}, viajesFalsos{}, Resultado{NoAtribuida: true}, nil, nil, nil},
		{"unidad vacía", enlacesFalsos{}, dispositivosFalsos{d: DispositivoGPS{UnidadID: texto("")}}, viajesFalsos{}, Resultado{NoAtribuida: true}, nil, nil, nil},
		{"unidad sin viaje en curso", enlacesFalsos{}, dispositivosFalsos{d: DispositivoGPS{UnidadID: texto("u-1")}}, viajesFalsos{}, Resultado{SinViaje: true}, texto("u-1"), nil, nil},
		{"con viaje", enlacesFalsos{}, dispositivosFalsos{d: DispositivoGPS{UnidadID: texto("u-1")}}, viajesFalsos{v: viaje, ok: true}, Resultado{}, texto("u-1"), texto("viaje-1"), texto("cliente-1")},
		{"enlazado: unidad por enlace, sin consultar dispositivo_gps", enlacesFalsos{r: Resolucion{Enlazado: true, UnidadID: texto("u-2")}}, dispositivosFalsos{err: errors.New("no debe consultarse dispositivo_gps")}, viajesFalsos{}, Resultado{SinViaje: true}, texto("u-2"), nil, nil},
		{"enlazado sin unidad: no cae a dispositivo_gps", enlacesFalsos{r: Resolucion{Enlazado: true}}, dispositivosFalsos{d: DispositivoGPS{UnidadID: texto("u-vieja")}}, viajesFalsos{}, Resultado{NoAtribuida: true}, nil, nil, nil},
		{"enlazado con viaje", enlacesFalsos{r: Resolucion{Enlazado: true, UnidadID: texto("u-2")}}, dispositivosFalsos{err: errors.New("no debe consultarse dispositivo_gps")}, viajesFalsos{v: viaje, ok: true}, Resultado{}, texto("u-2"), texto("viaje-1"), texto("cliente-1")},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			reg := &registroFalso{insertada: true}
			got, err := (&Atribuidor{c.enl, c.disp, c.viajes, reg}).Registrar(context.Background(), posicionPrueba)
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
	disp := dispositivosFalsos{d: DispositivoGPS{UnidadID: texto("u-1")}}
	got, err := (&Atribuidor{enlacesFalsos{}, disp, viajesFalsos{}, &registroFalso{insertada: false}}).Registrar(context.Background(), posicionPrueba)
	if err != nil || !got.Duplicada {
		t.Fatalf("quería duplicada sin error: %+v %v", got, err)
	}

	boom := errors.New("falla de base")
	for nombre, a := range map[string]*Atribuidor{
		"enlace":      {enlacesFalsos{err: boom}, disp, viajesFalsos{}, &registroFalso{}},
		"dispositivo": {enlacesFalsos{}, dispositivosFalsos{err: boom}, viajesFalsos{}, &registroFalso{}},
		"viaje":       {enlacesFalsos{}, disp, viajesFalsos{err: boom}, &registroFalso{}},
		"registro":    {enlacesFalsos{}, disp, viajesFalsos{}, &registroFalso{err: boom}},
	} {
		if _, err := a.Registrar(context.Background(), posicionPrueba); !errors.Is(err, boom) {
			t.Errorf("%s: quería propagar el error, obtuve %v", nombre, err)
		}
	}
	// Un error al resolver no debe registrar una posición a medias.
	reg := &registroFalso{}
	_, _ = (&Atribuidor{enlacesFalsos{}, disp, viajesFalsos{err: boom}, reg}).Registrar(context.Background(), posicionPrueba)
	if reg.llamadas != 0 {
		t.Fatal("no debía registrar tras un error de resolución")
	}
}
