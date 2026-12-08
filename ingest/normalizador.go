package ingest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
)

// Muestra reune los campos crudos que un adaptador de proveedor entrega al
// normalizador. Lat/Lon son punteros para distinguir un cero válido de un dato
// ausente. LocatedAt es el instante que reporta el proveedor y ReceivedAt el
// instante de recepción en Argos; se conservan por separado (DEC-159 #6).
// Number y VIN son atributos del dispositivo del proveedor; no se escriben en
// logs ni forman parte de la dedup_key (el payload tampoco, DEC-170).
type Muestra struct {
	Fuente         string
	Objeto         string
	VehicleID      string
	Number         string
	VIN            string
	Lat            *float64
	Lon            *float64
	LocatedAt      time.Time
	ReceivedAt     time.Time
	Rumbo          *float64
	Velocidad      *float64
	EstadoVehiculo *string
	// Direccion es la dirección legible que manda el proveedor (DEC-165 #5).
	// Sensible como las coordenadas: nunca a logs, errores ni métricas.
	Direccion *string
	Payload   json.RawMessage
}

// PosicionNormalizada es la forma canónica interna de una posición. No lleva
// unidad, viaje ni cliente: esa atribución es de procesamiento (DEC-159 #8).
// Number y VIN viajan con la muestra para registrar el dispositivo.
type PosicionNormalizada struct {
	Fuente         string
	Objeto         string
	VehicleID      string
	Number         string
	VIN            string
	Lat            float64
	Lon            float64
	LocatedAt      time.Time
	ReceivedAt     time.Time
	Rumbo          *float64
	Velocidad      *float64
	EstadoVehiculo *string
	Direccion      *string // sensible: nunca a logs, errores ni métricas
	Payload        json.RawMessage
	DedupKey       string
}

// Normalizar valida una muestra cruda y produce la posición canónica. Es una
// función pura: no consulta reloj, red ni base de datos. La dedup_key se
// calcula sobre fuente, vehículo y located_at, sin el payload, para que la misma
// muestra por polling y por webhook (payloads distintos) dé la misma llave.
func Normalizar(m Muestra) (PosicionNormalizada, error) {
	if m.Fuente == "" {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: falta fuente")
	}
	if m.Objeto == "" {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: falta objeto")
	}
	if m.VehicleID == "" {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: falta vehicle_id")
	}
	if m.Lat == nil || m.Lon == nil {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: faltan coordenadas")
	}
	if *m.Lat < -90 || *m.Lat > 90 {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: lat fuera de rango")
	}
	if *m.Lon < -180 || *m.Lon > 180 {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: lon fuera de rango")
	}
	if m.LocatedAt.IsZero() {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: falta located_at")
	}
	if m.ReceivedAt.IsZero() {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: falta received_at")
	}

	if len(m.Payload) == 0 || !json.Valid(m.Payload) {
		return PosicionNormalizada{}, platformerrors.NewValidacion("ingest: payload inválido: no es JSON válido")
	}

	return PosicionNormalizada{
		Fuente:         m.Fuente,
		Objeto:         m.Objeto,
		VehicleID:      m.VehicleID,
		Number:         m.Number,
		VIN:            m.VIN,
		Lat:            *m.Lat,
		Lon:            *m.Lon,
		LocatedAt:      m.LocatedAt,
		ReceivedAt:     m.ReceivedAt,
		Rumbo:          m.Rumbo,
		Velocidad:      m.Velocidad,
		EstadoVehiculo: m.EstadoVehiculo,
		Direccion:      textoSinVacios(m.Direccion),
		Payload:        append(json.RawMessage(nil), m.Payload...),
		DedupKey:       llaveDedup(m.Fuente, m.VehicleID, m.LocatedAt),
	}, nil
}

// textoSinVacios devuelve nil si el texto es nil o solo tiene espacios.
func textoSinVacios(s *string) *string {
	if s == nil {
		return nil
	}
	t := strings.TrimSpace(*s)
	if t == "" {
		return nil
	}
	return &t
}

// llaveDedup calcula la identidad de la muestra: fuente, vehicle_id y located_at.
// located_at entra como instante UTC en RFC3339Nano (precisión completa del
// proveedor, sin ceros finales). El prefijo de longitud evita ambigüedades.
func llaveDedup(fuente, vehicleID string, locatedAt time.Time) string {
	h := sha256.New()
	for _, parte := range []string{
		fuente,
		vehicleID,
		locatedAt.UTC().Format(time.RFC3339Nano),
	} {
		fmt.Fprintf(h, "%d:", len(parte))
		h.Write([]byte(parte))
	}
	return hex.EncodeToString(h.Sum(nil))
}
