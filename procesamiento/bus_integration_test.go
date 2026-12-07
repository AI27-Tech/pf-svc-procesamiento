package procesamiento_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/registro"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	natsbus "github.com/AI27-Tech/pf-pkg-platform-go/bus/nats"
	"github.com/AI27-Tech/pf-svc-procesamiento/procesamiento"
	"github.com/google/uuid"
)

// busReal levanta un nats-server con JetStream (NATS_SERVER_BIN) y devuelve el
// durable de platform-go sobre él. Sin el binario, la prueba se salta.
func busReal(t *testing.T) *natsbus.Durable {
	t.Helper()
	bin := os.Getenv("NATS_SERVER_BIN")
	if bin == "" {
		t.Skip("se salta la prueba por el bus: NATS_SERVER_BIN no está definido")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	requiere(t, err)
	puerto := l.Addr().(*net.TCPAddr).Port
	requiere(t, l.Close())
	srv := exec.Command(bin, "-js", "-a", "127.0.0.1", "-p", fmt.Sprint(puerto), "-sd", t.TempDir())
	requiere(t, srv.Start())
	t.Cleanup(func() { _ = srv.Process.Kill(); _ = srv.Wait() })

	var conn *natsbus.Conexion
	for i := 0; i < 50; i++ {
		if conn, err = natsbus.Conectar(fmt.Sprintf("nats://127.0.0.1:%d", puerto)); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	requiere(t, err)
	t.Cleanup(func() { _ = conn.Cerrar() })

	tipos := make([]bus.TipoRegistrado, 0, len(registro.Tipos))
	for _, r := range registro.Tipos {
		tipos = append(tipos, bus.TipoRegistrado{Tipo: r.Tipo, Version: int(r.Version)})
	}
	// MaxIntentos bajo: un evento inválido tratado como transitorio se reintenta
	// y acaba en cuarentena, que la prueba revisa.
	d, err := natsbus.Nuevo(conn, bus.NuevoRegistry(tipos), natsbus.OpcionesDurable{MaxIntentos: 3, AckWait: time.Second})
	requiere(t, err)
	return d
}

func publicar(t *testing.T, e *entorno, d *natsbus.Durable, tipo, agregado, payload string) {
	t.Helper()
	version := 0
	for _, r := range registro.Tipos {
		if r.Tipo == tipo {
			version = int(r.Version)
		}
	}
	if version == 0 {
		t.Fatalf("tipo %s fuera del registro del contrato", tipo)
	}
	requiere(t, d.Publish(e.ctx, bus.Sobre{
		EventoID: uuid.NewString(), Tipo: tipo, Version: version, AgregadoID: agregado,
		Sensibilidad: bus.SensibilidadAmplia, OcurridoEn: time.Now().UTC(), Payload: []byte(payload),
	}))
}

func eventualmente(t *testing.T, nombre string, ok func() bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if ok() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no se cumplió a tiempo: %s", nombre)
}

// Suscribir despacha por el bus real los tres grupos de tipos (viaje.*,
// enlace_motive.cambiado, unidad.cambiada) y los proyecta; un evento inválido
// no se reintenta (con MaxAckPending 1 bloquearía viaje.*).
func TestSuscribirPorElBus(t *testing.T) {
	e := preparar(t)
	d := busReal(t)
	proy, en := proyeccion(e), enlaces(e)
	w, err := procesamiento.Suscribir(d, proy, en, parametros(e))
	requiere(t, err)
	ctx, cancelar := context.WithCancel(e.ctx)
	hecho := make(chan struct{})
	go func() { defer close(hecho); _ = w.Run(ctx) }()
	t.Cleanup(func() { cancelar(); <-hecho })

	// Un inválido de cada proyección, antes de lo válido.
	publicar(t, e, d, procesamiento.TipoEnlaceMotive, "inv1", `{"enlace_id":""}`)
	publicar(t, e, d, "viaje.creado", "inv2", `no es json`)

	const viajeID = "11111111-1111-4111-8111-111111111111"
	publicar(t, e, d, "viaje.creado", viajeID, fmt.Sprintf(`{"viaje_id":%q,"estado":"APROBADO","cliente_id":"c1","creado_en":"2026-12-03T09:00:00Z"}`, viajeID))
	publicar(t, e, d, "viaje.asignado", viajeID, fmt.Sprintf(`{"viaje_id":%q,"unidades_ids":["u1"],"asignada_en":"2026-12-03T11:00:00Z"}`, viajeID))
	publicar(t, e, d, "viaje.estado_cambiado", viajeID, fmt.Sprintf(`{"viaje_id":%q,"a_estado":"EN_TRANSITO","cambiado_en":"2026-12-03T20:00:00Z"}`, viajeID))
	publicar(t, e, d, procesamiento.TipoEnlaceMotive, "e1",
		`{"enlace_id":"e1","fuente":"motive","vehicle_id":"m1","vehiculo_id":"veh-X","vigente_desde":"2026-12-01T00:00:00Z","causa":"alta","cambiado_en":"2026-12-01T00:00:00Z"}`)
	publicar(t, e, d, procesamiento.TipoUnidad, "u1",
		`{"unidad_id":"u1","vehiculo_id":"veh-X","activa":true,"cambiada_en":"2026-12-01T00:00:00Z"}`)

	eventualmente(t, "viaje.* proyectado tras dos eventos inválidos", func() bool {
		v, ok, err := proy.ViajeEnCurso(e.ctx, "u1")
		return err == nil && ok && v.ViajeID == viajeID
	})
	eventualmente(t, "enlace y unidad proyectados", func() bool {
		u, err := en.Resolver(e.ctx, "motive", "m1", h(2))
		return err == nil && u != nil && *u == "u1"
	})
	// Los inválidos se acusaron (con log): no se reintentaron hasta cuarentena.
	time.Sleep(time.Second)
	if q := d.Cuarentena(); len(q) != 0 {
		t.Fatalf("eventos inválidos en cuarentena (reintentados como transitorios): %v", q)
	}
}
