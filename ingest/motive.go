package ingest

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	platformerrors "github.com/AI27-Tech/pf-pkg-platform-go/errors"
)

// Los adaptadores de este archivo solo parsean: reciben el cuerpo del mensaje
// como []byte. No abren conexiones, no autentican y no conocen HTTP ni SQS.
//
// La forma de polling v3 se verificó contra la API real (DEC-159 #3): envelope
// vehicles + pagination y posición dentro de current_location. Los fixtures de
// prueba son sintéticos; no se versionan payloads reales ni datos del parque.
// La forma exacta de webhooks v2 sigue pendiente de verificación (DEC-159 #4).

const (
	fuenteMotive = "motive"
	objetoUnidad = "unidad"
)

type paginacionPolling struct {
	PerPage int `json:"per_page"`
	PageNo  int `json:"page_no"`
	Total   int `json:"total"`
}

type ubicacionPolling struct {
	Lat          *float64 `json:"lat"`
	Lon          *float64 `json:"lon"`
	Bearing      *float64 `json:"bearing"`
	KPH          *float64 `json:"kph"`
	LocatedAt    string   `json:"located_at"`
	VehicleState string   `json:"vehicle_state"`
}

type vehiculoPolling struct {
	ID              json.RawMessage   `json:"id"`
	VehicleID       json.RawMessage   `json:"vehicle_id"`
	Number          string            `json:"number"`
	VIN             string            `json:"vin"`
	CurrentLocation *ubicacionPolling `json:"current_location"`
}

// ParsePolling normaliza una respuesta de GET /v3/vehicle_locations. Acepta la
// forma verificada (vehicles + pagination, posición en current_location) y la
// previa (id como cadena o vehicle_id, sin pagination). Cada vehículo conserva
// su propio payload; received_at lo pone el reloj del sistema al parsear.
func ParsePolling(payload []byte) ([]PosicionNormalizada, error) {
	var respuesta struct {
		Vehicles   json.RawMessage    `json:"vehicles"`
		Pagination *paginacionPolling `json:"pagination"`
	}
	if err := json.Unmarshal(payload, &respuesta); err != nil {
		return nil, platformerrors.NewValidacion("ingest: polling: JSON inválido: %v", err)
	}
	if len(respuesta.Vehicles) == 0 {
		return nil, platformerrors.NewValidacion("ingest: polling: falta vehicles")
	}
	var vehiculos []json.RawMessage
	if err := json.Unmarshal(respuesta.Vehicles, &vehiculos); err != nil {
		return nil, platformerrors.NewValidacion("ingest: polling: vehicles no es una lista: %v", err)
	}

	receivedAt := time.Now().UTC()
	posiciones := make([]PosicionNormalizada, 0, len(vehiculos))
	for i, raw := range vehiculos {
		var v vehiculoPolling
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, platformerrors.NewValidacion("ingest: polling: vehículo %d inválido: %v", i, err)
		}
		vehicleID, err := primerID(v.ID, v.VehicleID)
		if err != nil {
			return nil, platformerrors.NewValidacion("ingest: polling: vehículo %d: %v", i, err)
		}
		if v.CurrentLocation == nil {
			return nil, platformerrors.NewValidacion("ingest: polling: vehículo %s sin current_location", vehicleID)
		}
		locatedAt, err := tiempoRFC3339("located_at", v.CurrentLocation.LocatedAt)
		if err != nil {
			return nil, platformerrors.NewValidacion("ingest: polling: vehículo %s: %v", vehicleID, err)
		}
		posicion, err := Normalizar(Muestra{
			Fuente:         fuenteMotive,
			Objeto:         objetoUnidad,
			VehicleID:      vehicleID,
			Number:         v.Number,
			VIN:            v.VIN,
			Lat:            v.CurrentLocation.Lat,
			Lon:            v.CurrentLocation.Lon,
			LocatedAt:      locatedAt,
			ReceivedAt:     receivedAt,
			Rumbo:          v.CurrentLocation.Bearing,
			Velocidad:      v.CurrentLocation.KPH,
			EstadoVehiculo: textoOpcional(v.CurrentLocation.VehicleState),
			Payload:        raw,
		})
		if err != nil {
			return nil, err
		}
		posiciones = append(posiciones, posicion)
	}
	return posiciones, nil
}

type datosWebhook struct {
	VehicleID    json.RawMessage `json:"vehicle_id"`
	Lat          *float64        `json:"lat"`
	Lon          *float64        `json:"lon"`
	Bearing      *float64        `json:"bearing"`
	Speed        *float64        `json:"speed"`
	LocatedAt    string          `json:"located_at"`
	VehicleState string          `json:"vehicle_state"`
	Type         string          `json:"type"`
}

// ParseWebhookV2 normaliza un evento sintético de webhook v2. El payload que se
// conserva es el evento completo, incluido su identificador si lo trae.
// received_at lo pone el reloj del sistema al parsear.
func ParseWebhookV2(payload []byte) ([]PosicionNormalizada, error) {
	var evento struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(payload, &evento); err != nil {
		return nil, platformerrors.NewValidacion("ingest: webhook v2: JSON inválido: %v", err)
	}
	if len(evento.Data) == 0 {
		return nil, platformerrors.NewValidacion("ingest: webhook v2: falta data")
	}
	var d datosWebhook
	if err := json.Unmarshal(evento.Data, &d); err != nil {
		return nil, platformerrors.NewValidacion("ingest: webhook v2: data inválida: %v", err)
	}
	vehicleID, err := primerID(d.VehicleID)
	if err != nil {
		return nil, platformerrors.NewValidacion("ingest: webhook v2: %v", err)
	}
	locatedAt, err := tiempoRFC3339("located_at", d.LocatedAt)
	if err != nil {
		return nil, platformerrors.NewValidacion("ingest: webhook v2: %v", err)
	}
	estado := d.VehicleState
	if estado == "" {
		estado = d.Type
	}
	posicion, err := Normalizar(Muestra{
		Fuente:         fuenteMotive,
		Objeto:         objetoUnidad,
		VehicleID:      vehicleID,
		Lat:            d.Lat,
		Lon:            d.Lon,
		LocatedAt:      locatedAt,
		ReceivedAt:     time.Now().UTC(),
		Rumbo:          d.Bearing,
		Velocidad:      d.Speed,
		EstadoVehiculo: textoOpcional(estado),
		Payload:        payload,
	})
	if err != nil {
		return nil, err
	}
	return []PosicionNormalizada{posicion}, nil
}

// primerID acepta el identificador como cadena o número JSON. Devuelve el
// primero presente; si ninguno existe o no es escalar, es un error de forma.
func primerID(crudos ...json.RawMessage) (string, error) {
	for _, raw := range crudos {
		if len(raw) == 0 {
			continue
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			if strings.TrimSpace(s) != "" {
				return s, nil
			}
			continue
		}
		var n json.Number
		if err := json.Unmarshal(raw, &n); err == nil {
			return idNumerico(n), nil
		}
		return "", fmt.Errorf("vehicle_id no es cadena ni número")
	}
	return "", fmt.Errorf("falta vehicle_id")
}

// idNumerico serializa el id sin decimales: un id JSON 900001.0 se devuelve
// como "900001". big.Rat evita perder precisión con ids grandes.
func idNumerico(n json.Number) string {
	if i, err := n.Int64(); err == nil {
		return strconv.FormatInt(i, 10)
	}
	if r, ok := new(big.Rat).SetString(n.String()); ok && r.IsInt() {
		return r.Num().String()
	}
	return n.String()
}

func textoOpcional(valor string) *string {
	if valor == "" {
		return nil
	}
	return &valor
}

func tiempoRFC3339(campo, valor string) (time.Time, error) {
	if strings.TrimSpace(valor) == "" {
		return time.Time{}, fmt.Errorf("falta %s", campo)
	}
	t, err := time.Parse(time.RFC3339, valor)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s no es RFC3339: %w", campo, err)
	}
	return t, nil
}
