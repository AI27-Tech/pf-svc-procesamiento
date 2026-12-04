package procesamiento

import (
	"context"
	"fmt"
	"time"

	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

// Los puertos los declara el consumidor (Atribuidor). Almacen y
// ProyeccionAsignacion los cumplen.
type (
	resolvedorUnidad interface {
		Resolver(ctx context.Context, fuente, vehicleID string, t time.Time) (*string, error)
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
	// NoAtribuida: en el instante de la muestra el vehículo no tiene enlace
	// vigente, o su vehículo no tiene unidad vigente. Se guarda con unidad_id nulo
	// (DEC-159 #7).
	NoAtribuida bool
	// SinViaje: la unidad no tiene viaje en curso; se guarda sin viaje ni cliente.
	SinViaje bool
}

// Atribuidor resuelve la unidad, el viaje y el cliente de una posición normalizada
// y la registra. El cliente sale del viaje, nunca del roster de la unidad (DEC-159 #6).
type Atribuidor struct {
	enlaces    resolvedorUnidad
	viajes     buscadorViajes
	posiciones registradorPosiciones
}

// NuevoAtribuidor arma el atribuidor sobre el almacén y las proyecciones de
// enlace y de asignación.
func NuevoAtribuidor(a *Almacen, e *ProyeccionEnlace, p *ProyeccionAsignacion) *Atribuidor {
	return &Atribuidor{enlaces: e, viajes: p, posiciones: a}
}

// Registrar atribuye y registra una posición:
//
//  1. (fuente, vehicle_id) → enlace vigente en located_at → vehículo del
//     catálogo → unidad vigente en located_at (E2-T12, DEC-163). Sin enlace o
//     sin unidad en ese instante la posición queda no atribuida; no se adivina.
//     No hay respaldo por otra tabla: un evento aún no recibido deja la muestra
//     sin atribuir (gps_id queda nulo), y reatribuir la completa al llegar.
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

	u, err := a.enlaces.Resolver(ctx, n.Fuente, n.VehicleID, n.LocatedAt)
	if err != nil {
		return r, err
	}
	if p.UnidadID = u; u == nil {
		r.NoAtribuida = true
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
