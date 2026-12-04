package procesamiento

import (
	"context"
	"fmt"

	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

// Los puertos los declara el consumidor (Atribuidor). Almacen y
// ProyeccionAsignacion los cumplen.
type (
	buscadorDispositivos interface {
		Dispositivo(ctx context.Context, fuente, vehicleID string) (DispositivoGPS, error)
	}
	buscadorViajes interface {
		ViajeEnCurso(ctx context.Context, unidadID string) (UnidadViaje, bool, error)
	}
	registradorPosiciones interface {
		RegistrarPosicion(ctx context.Context, p Posicion) (bool, error)
	}
)

// Resultado describe qué pasó con una posición. Los indicadores son
// independientes: una posición duplicada también puede ser no atribuida.
type Resultado struct {
	// Duplicada: la dedup_key ya existía y no se insertó otra muestra. Aun así
	// puede haberse completado su unidad o el viaje del estado vivo (DT-38).
	Duplicada bool
	// NoAtribuida: el vehículo no tiene dispositivo registrado o su dispositivo
	// no tiene unidad. Se guarda con unidad_id nulo (DEC-159 #7).
	NoAtribuida bool
	// SinViaje: la unidad no tiene viaje en curso; se guarda sin viaje ni cliente.
	SinViaje bool
}

// Atribuidor resuelve la unidad, el viaje y el cliente de una posición normalizada
// y la registra. El cliente sale del viaje, nunca del roster de la unidad (DEC-159 #6).
type Atribuidor struct {
	dispositivos buscadorDispositivos
	viajes       buscadorViajes
	posiciones   registradorPosiciones
}

// NuevoAtribuidor arma el atribuidor sobre el almacén y la proyección de asignación.
func NuevoAtribuidor(a *Almacen, p *ProyeccionAsignacion) *Atribuidor {
	return &Atribuidor{dispositivos: a, viajes: p, posiciones: a}
}

// Registrar atribuye y registra una posición:
//
//  1. (fuente, vehicle_id) → dispositivo_gps → unidad_id. Sin dispositivo o sin
//     unidad la posición queda no atribuida; no se adivina la unidad.
//  2. unidad_id → viaje en curso → viaje_id y cliente_id. Sin viaje queda solo
//     con la unidad.
//  3. RegistrarPosicion (deduplica, no retrocede el estado vivo y completa la
//     atribución de una muestra repetida).
//
// Un error de lectura o escritura se devuelve sin registrar: la dedup_key hace
// seguro reintentar en el siguiente ciclo.
func (a *Atribuidor) Registrar(ctx context.Context, n ingest.PosicionNormalizada) (Resultado, error) {
	var r Resultado
	p := Posicion{PosicionNormalizada: n}

	d, err := a.dispositivos.Dispositivo(ctx, n.Fuente, n.VehicleID)
	switch {
	case platformerrors.AsCategory(err) == platformerrors.CategoryNoEncontrado:
		r.NoAtribuida = true
	case err != nil:
		return r, fmt.Errorf("procesamiento: resolver dispositivo: %w", err)
	default:
		p.GPSID = d.GPSID
		if d.UnidadID == nil || *d.UnidadID == "" {
			r.NoAtribuida = true
		} else {
			p.UnidadID = d.UnidadID
		}
	}

	if p.UnidadID != nil {
		v, ok, err := a.viajes.ViajeEnCurso(ctx, *p.UnidadID)
		if err != nil {
			return r, fmt.Errorf("procesamiento: resolver viaje: %w", err)
		}
		if ok {
			p.ViajeID, p.ClienteID = &v.ViajeID, &v.ClienteID
		} else {
			r.SinViaje = true
		}
	}

	insertada, err := a.posiciones.RegistrarPosicion(ctx, p)
	if err != nil {
		return r, err
	}
	r.Duplicada = !insertada
	return r, nil
}
