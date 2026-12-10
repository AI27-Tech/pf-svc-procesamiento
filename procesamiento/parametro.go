package procesamiento

import (
	"context"
	"fmt"
	"time"

	eventosv1 "github.com/AI27-Tech/pf-pkg-contracts/packages/api-client-go/eventos/ai27/eventos/v1"
	"github.com/AI27-Tech/pf-pkg-platform-go/bus"
	"github.com/AI27-Tech/pf-pkg-platform-go/pgxpool"
	"github.com/jackc/pgx/v5"
)

// TipoParametro es el evento con que Catálogos publica un parámetro operativo
// (E2-T14, DEC-166 #5). procesamiento no lee Catálogos (DEC-159 #16.13): guarda
// su propia copia de los dos que necesita.
const TipoParametro = "parametro.cambiado"

// Nombres de los parámetros y su valor inicial, vigente mientras no llegue
// ningún evento de ese nombre. La alerta pasó de 60 s a 90 s al medir la edad
// contra el último sondeo (DEC-170); Catálogos la puede editar.
const (
	ParametroFrescura       = "frescura_posicion"
	ParametroAlertaSinSenal = "alerta_sin_senal"

	FrescuraInicial       = 300 * time.Second
	AlertaSinSenalInicial = 90 * time.Second
)

// Plazos son los dos tiempos con que se evalúa una posición.
type Plazos struct {
	Frescura, Alerta time.Duration
	// CambiadoEn es el cambiado_en más reciente de los dos; cero si ninguno llegó.
	CambiadoEn time.Time
}

// ProyeccionParametro guarda parametro.cambiado con el pool del rol
// op_procesamiento y entrega los plazos vigentes.
type ProyeccionParametro struct {
	pool *pgxpool.Pool
}

// NuevaProyeccionParametro construye la proyección sobre el pool del módulo.
func NuevaProyeccionParametro(pool *pgxpool.Pool) *ProyeccionParametro {
	return &ProyeccionParametro{pool: pool}
}

// Procesar guarda el valor y su cambiado_en en la misma transacción que el
// inbox. Gana el cambiado_en más reciente aunque llegue desordenado; uno igual o
// anterior al guardado es no-op. Un nombre desconocido o un valor <= 0 se
// ignoran (el contrato los declara no venenosos).
func (p *ProyeccionParametro) Procesar(ctx context.Context, s bus.Sobre) error {
	var m eventosv1.ParametroCambiado
	if err := decodificador.Unmarshal(s.Payload, &m); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrPayloadInvalido, TipoParametro, err)
	}
	if m.GetCambiadoEn() == nil {
		return fmt.Errorf("%w: %s sin cambiado_en", ErrPayloadInvalido, TipoParametro)
	}
	if n := m.GetNombre(); (n != ParametroFrescura && n != ParametroAlertaSinSenal) || m.GetValorSegundos() <= 0 {
		return nil
	}
	return conInbox(ctx, p.pool, s, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO procesamiento.parametro (nombre, valor_segundos, cambiado_en)
			VALUES ($1, $2, $3)
			ON CONFLICT (nombre) DO UPDATE SET
			  valor_segundos = EXCLUDED.valor_segundos, cambiado_en = EXCLUDED.cambiado_en
			WHERE EXCLUDED.cambiado_en > procesamiento.parametro.cambiado_en`,
			m.GetNombre(), m.GetValorSegundos(), m.GetCambiadoEn().AsTime())
		if err != nil {
			return fmt.Errorf("procesamiento: guardar parámetro %s: %w", m.GetNombre(), err)
		}
		return nil
	})
}

// Plazos lee los valores persistidos; los iniciales rigen para el que nunca llegó.
func (p *ProyeccionParametro) Plazos(ctx context.Context) (Plazos, error) {
	return leerPlazos(ctx, p.pool)
}

type consultador interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func leerPlazos(ctx context.Context, q consultador) (Plazos, error) {
	pl := Plazos{Frescura: FrescuraInicial, Alerta: AlertaSinSenalInicial}
	filas, err := q.Query(ctx, `SELECT nombre, valor_segundos, cambiado_en FROM procesamiento.parametro`)
	if err != nil {
		return Plazos{}, fmt.Errorf("procesamiento: leer parámetros: %w", err)
	}
	defer filas.Close()
	for filas.Next() {
		var (
			nombre string
			seg    int32
			en     time.Time
		)
		if err := filas.Scan(&nombre, &seg, &en); err != nil {
			return Plazos{}, fmt.Errorf("procesamiento: leer parámetros: %w", err)
		}
		switch nombre {
		case ParametroFrescura:
			pl.Frescura = time.Duration(seg) * time.Second
		case ParametroAlertaSinSenal:
			pl.Alerta = time.Duration(seg) * time.Second
		}
		if en.After(pl.CambiadoEn) {
			pl.CambiadoEn = en
		}
	}
	if err := filas.Err(); err != nil {
		return Plazos{}, fmt.Errorf("procesamiento: leer parámetros: %w", err)
	}
	return pl, nil
}
