package procesamiento

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// La cancelación del cliente no es error del servicio; un fallo real, un
// timeout propio y un `context canceled` con la petición viva sí lo son.
func TestEscribirErrorCancelacion(t *testing.T) {
	cancelado := func() context.Context {
		c, cancel := context.WithCancel(context.Background())
		cancel()
		return c
	}
	vencido := func() context.Context {
		c, cancel := context.WithTimeout(context.Background(), 0)
		t.Cleanup(cancel)
		return c
	}
	casos := []struct {
		nombre    string
		ctx       context.Context
		err       error
		wantError bool
		status    int
	}{
		{"cliente cancela", cancelado(), fmt.Errorf("pg: %w", context.Canceled), false, 499},
		{"error real", context.Background(), errors.New("boom"), true, 500},
		{"timeout del servicio", vencido(), fmt.Errorf("pg: %w", context.DeadlineExceeded), true, 500},
		{"canceled con petición viva (apagado)", context.Background(), fmt.Errorf("pg: %w", context.Canceled), true, 500},
		{"canceló el cliente pero falló otra cosa", cancelado(), errors.New("boom"), true, 500},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&buf, nil)) // nivel Info: Debug no sale
			r := httptest.NewRequest(http.MethodGet, "/x", nil).WithContext(c.ctx)
			w := httptest.NewRecorder()
			escribirError(w, r, log, c.err)
			if got := strings.Contains(buf.String(), `"level":"ERROR"`); got != c.wantError {
				t.Fatalf("ERROR en log = %v, quería %v: %s", got, c.wantError, buf.String())
			}
			if w.Code != c.status {
				t.Fatalf("status %d, quería %d", w.Code, c.status)
			}
			if c.status == 499 && w.Body.Len() != 0 {
				t.Fatalf("499 no debe llevar cuerpo: %s", w.Body.String())
			}
		})
	}
}
