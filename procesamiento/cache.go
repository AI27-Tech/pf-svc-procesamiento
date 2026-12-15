package procesamiento

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"
)

// Caché por viaje de las dos lecturas del mapa del panel (DEC-176 #1). El panel
// pide posiciones y canal de cada viaje visible cada ~15 s; sin caché, cada
// petición recalcula todo en la base aunque los datos no hayan cambiado.
//
// Una entrada vale mientras la versión de datos del proceso sea la misma con la
// que se llenó y no pase cacheMaxAge desde que se leyó la base. La versión la
// suben el polling al terminar cada ciclo y las proyecciones al aplicar cada
// evento, así que la caché no agrega retraso de producto. El tope cubre lo que la
// versión no ve: una réplica que no recibió el evento, y las vigencias de enlace o
// de unidad que empiezan o terminan con el reloj (PosicionVigente y
// TieneGPSEnlazado resuelven el vehículo vigente «ahora»).

// cacheMaxAge es el tope técnico de una entrada aunque la versión no cambie.
const cacheMaxAge = IntervaloPollingMeta

// fillTimeout acota la lectura que llena una entrada. Es mayor que el presupuesto
// del bff hacia tracking (PresupuestoProcesamiento, 2 s) a propósito: con la base
// lenta, el bff corta primero y la petición termina como cancelación del cliente
// (499, log Debug), igual que sin caché, en vez de un 500 por el plazo propio de
// la lectura. La lectura sigue hasta 3 s y llena la entrada para las siguientes.
const fillTimeout = 3 * time.Second

// viajeCache guarda por viaje el resultado de una lectura. Los errores no se
// guardan. El valor guardado se comparte entre peticiones: quien lo recibe no lo
// modifica.
type viajeCache[T any] struct {
	version *atomic.Uint64
	group   singleflight.Group

	mu      sync.Mutex
	entries map[uuid.UUID]cacheEntry[T]
}

type cacheEntry[T any] struct {
	value   T
	version uint64
	readAt  time.Time
}

func newViajeCache[T any](version *atomic.Uint64) *viajeCache[T] {
	return &viajeCache[T]{version: version, entries: map[uuid.UUID]cacheEntry[T]{}}
}

func (e cacheEntry[T]) valid(version uint64, now time.Time) bool {
	return e.version == version && now.Sub(e.readAt) < cacheMaxAge
}

// get devuelve la entrada vigente del viaje o la llena con read. Las peticiones
// del mismo viaje y la misma versión comparten UNA lectura. La lectura no hereda
// la cancelación de quien la inició (lleva su propio plazo), y cada petición
// espera respetando su propio ctx: si una se cancela, las demás reciben el
// resultado.
func (c *viajeCache[T]) get(ctx context.Context, viajeID uuid.UUID, read func(context.Context) (T, error)) (T, error) {
	// La versión se toma ANTES de leer: un cambio que confirme durante la lectura
	// sube la versión y deja esta entrada vieja en cuanto termina.
	version := c.version.Load()
	c.mu.Lock()
	e, ok := c.entries[viajeID]
	c.mu.Unlock()
	if ok && e.valid(version, time.Now()) {
		return e.value, nil
	}
	// La versión va en la llave: una petición posterior a un cambio no se une a
	// una lectura que empezó antes de él.
	key := viajeID.String() + "@" + strconv.FormatUint(version, 10)
	var zero T
	for {
		ch := c.group.DoChan(key, func() (v any, err error) {
			// Un pánico en la lectura se devuelve como error: DoChan lo relanzaría en
			// otra gorutina, fuera del recover de net/http, y tumbaría todo tracking.
			defer func() {
				if p := recover(); p != nil {
					err = fmt.Errorf("procesamiento: pánico al leer el viaje %s: %v", viajeID, p)
				}
			}()
			fillCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fillTimeout)
			defer cancel()
			readAt := time.Now() // el tope cuenta desde que se leyó la base, no desde que terminó
			val, err := read(fillCtx)
			if err == nil {
				c.store(viajeID, cacheEntry[T]{value: val, version: version, readAt: readAt})
			}
			return val, err
		})
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case r := <-ch:
			// El llenado no hereda el plazo de nadie, así que DeadlineExceeded es su
			// fillTimeout. Quien se unió tarde a ese llenado todavía tiene presupuesto:
			// lee de nuevo en vez de responder 500, como haría sin caché.
			if errors.Is(r.Err, context.DeadlineExceeded) && ctx.Err() == nil {
				continue
			}
			if r.Err != nil {
				return zero, r.Err
			}
			return r.Val.(T), nil
		}
	}
}

// store guarda la entrada si sigue vigente y desaloja las vencidas, así el mapa
// solo tiene viajes leídos en la versión actual y dentro del tope.
// shortcut: barre todo el mapa en cada llenado (O(viajes) por llenado); si una réplica atiende miles de viajes visibles, barrer una vez por versión.
func (c *viajeCache[T]) store(viajeID uuid.UUID, e cacheEntry[T]) {
	version, now := c.version.Load(), time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, old := range c.entries {
		if !old.valid(version, now) {
			delete(c.entries, id)
		}
	}
	if e.valid(version, now) {
		c.entries[viajeID] = e
	}
}
