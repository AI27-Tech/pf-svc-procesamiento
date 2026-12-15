package procesamiento

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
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
	backoff func(n int) time.Duration // espera antes del reintento n; backoff salvo en pruebas

	mu      sync.Mutex
	entries map[uuid.UUID]cacheEntry[T]
}

type cacheEntry[T any] struct {
	value   T
	version uint64
	readAt  time.Time
}

func newViajeCache[T any](version *atomic.Uint64) *viajeCache[T] {
	return &viajeCache[T]{version: version, backoff: backoff, entries: map[uuid.UUID]cacheEntry[T]{}}
}

func (e cacheEntry[T]) valid(version uint64, now time.Time) bool {
	return e.version == version && now.Sub(e.readAt) < cacheMaxAge
}

// Reintento cuando un llenado vence por su propio fillTimeout (DEC-176 #1):
// exponencial con jitter completo, hasta fillAttempts intentos y con
// fillBackoffMax como techo de cada espera. El ctx de la petición corta el ciclo.
const (
	fillAttempts    = 15
	fillBackoffBase = 50 * time.Millisecond
	fillBackoffMax  = 3 * time.Second
)

// get devuelve la entrada vigente del viaje o la llena con read. Las peticiones
// del mismo viaje y la misma versión comparten UNA lectura. La lectura no hereda
// la cancelación de quien la inició (lleva su propio plazo), y cada petición
// espera respetando su propio ctx: si una se cancela, las demás reciben el
// resultado.
func (c *viajeCache[T]) get(ctx context.Context, viajeID uuid.UUID, read func(context.Context) (T, error)) (T, error) {
	var zero T
	for intento := 0; ; intento++ {
		v, err := c.attempt(ctx, viajeID, read)
		// El llenado no hereda el plazo de nadie, así que DeadlineExceeded es su
		// fillTimeout. Quien se unió tarde a ese llenado todavía puede tener
		// presupuesto: reintenta en vez de responder 500, como haría sin caché.
		if !errors.Is(err, context.DeadlineExceeded) {
			return v, err
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		if intento == fillAttempts-1 {
			return zero, err
		}
		t := time.NewTimer(c.backoff(intento))
		select {
		case <-ctx.Done():
			t.Stop()
			return zero, ctx.Err()
		case <-t.C:
		}
	}
}

// attempt es un intento de get. La versión y la llave se calculan en cada intento:
// si un cambio confirmó mientras se esperaba, el reintento lee la versión nueva y
// puede encontrar ya la entrada que llenó otra petición.
func (c *viajeCache[T]) attempt(ctx context.Context, viajeID uuid.UUID, read func(context.Context) (T, error)) (T, error) {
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
	var zero T
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return zero, r.Err
		}
		return r.Val.(T), nil
	}
}

// backoff es la espera antes del reintento n (desde 0): al azar entre 0 y
// min(fillBackoffMax, fillBackoffBase·2^n). El jitter completo evita que las
// peticiones que esperaban el mismo llenado vuelvan a la base a la vez.
func backoff(n int) time.Duration {
	techo := fillBackoffMax
	if n < 16 { // más allá ya pasa el techo, y el corrimiento se desbordaría
		techo = min(techo, fillBackoffBase<<n)
	}
	return rand.N(techo + 1)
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
