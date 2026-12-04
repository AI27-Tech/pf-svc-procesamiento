package procesamiento

import (
	"context"
	"fmt"
	"time"

	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
	"github.com/AI27-Tech/pf-svc-procesamiento/ingest"
)

// Los puertos los declara el consumidor (Atribuidor). Almacen y
// ProyeccionAsignacion los cumplen.
type (
	resolvedorUnidad interface {
		Resolver(ctx context.Context, fuente, vehicleID string, t time.Time) (Resolucion, error)
	}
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
	// NoAtribuida: en el instante de la muestra el vehículo no tiene enlace
	// vigente, o su vehículo no tiene unidad vigente (o, sin enlace alguno, no
	// tiene dispositivo con unidad). Se guarda con unidad_id nulo (DEC-159 #7).
	NoAtribuida bool
	// SinViaje: la unidad no tiene viaje en curso; se guarda sin viaje ni cliente.
	SinViaje bool
}

// Atribuidor resuelve la unidad, el viaje y el cliente de una posición normalizada
// y la registra. El cliente sale del viaje, nunca del roster de la unidad (DEC-159 #6).
type Atribuidor struct {
	enlaces      resolvedorUnidad
	dispositivos buscadorDispositivos
	viajes       buscadorViajes
	posiciones   registradorPosiciones
}

// NuevoAtribuidor arma el atribuidor sobre el almacén y las proyecciones de
// enlace y de asignación.
func NuevoAtribuidor(a *Almacen, e *ProyeccionEnlace, p *ProyeccionAsignacion) *Atribuidor {
	return &Atribuidor{enlaces: e, dispositivos: a, viajes: p, posiciones: a}
}

// Registrar atribuye y registra una posición:
//
//  1. (fuente, vehicle_id) → enlace vigente en located_at → vehículo del
//     catálogo → unidad vigente en located_at (E2-T12, DEC-163). Sin enlace o
//     sin unidad en ese instante la posición queda no atribuida; no se adivina.
//  2. TRANSITORIO: solo si el vehículo de Motive NUNCA ha tenido un enlace, se
//     usa la unidad de dispositivo_gps (la carga manual de la demo). Con
//     cualquier enlace, vigente o ya cerrado, dispositivo_gps no cuenta: un
//     enlace quitado o un vehículo dado de baja no se atribuye por la fila vieja.
//  3. unidad_id → viaje en curso → viaje_id y cliente_id. Sin viaje queda solo
//     con la unidad.
//  4. RegistrarPosicion (deduplica, no retrocede el estado vivo y completa la
//     atribución de una muestra repetida).
//
// Un error de lectura o escritura se devuelve sin registrar: la dedup_key hace
// seguro reintentar en el siguiente ciclo.
func (a *Atribuidor) Registrar(ctx context.Context, n ingest.PosicionNormalizada) (Resultado, error) {
	var r Resultado
	p := Posicion{PosicionNormalizada: n}

	res, err := a.enlaces.Resolver(ctx, n.Fuente, n.VehicleID, n.LocatedAt)
	if err != nil {
		return r, err
	}
	if res.Enlazado {
		if p.UnidadID = res.UnidadID; p.UnidadID == nil {
			r.NoAtribuida = true
		}
	} else if err := a.atribuirPorDispositivo(ctx, &p, &r); err != nil {
		return r, err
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

// atribuirPorDispositivo es la atribución transitoria por dispositivo_gps, para
// vehículos de Motive sin ningún enlace. Se retira cuando todos estén enlazados.
func (a *Atribuidor) atribuirPorDispositivo(ctx context.Context, p *Posicion, r *Resultado) error {
	d, err := a.dispositivos.Dispositivo(ctx, p.Fuente, p.VehicleID)
	switch {
	case platformerrors.AsCategory(err) == platformerrors.CategoryNoEncontrado:
		r.NoAtribuida = true
	case err != nil:
		return fmt.Errorf("procesamiento: resolver dispositivo: %w", err)
	default:
		p.GPSID = d.GPSID
		if d.UnidadID == nil || *d.UnidadID == "" {
			r.NoAtribuida = true
		} else {
			p.UnidadID = d.UnidadID
		}
	}
	return nil
}
