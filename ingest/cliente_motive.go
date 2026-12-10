package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// BaseURLMotive es la API pública de Motive; MOTIVE_API_BASE_URL la sobrescribe.
	BaseURLMotive = "https://api.gomotive.com"

	rutaUbicaciones   = "/v3/vehicle_locations"
	cabeceraAPIKey    = "X-API-Key"
	porPagina         = 100
	maxPaginas        = 200      // tope defensivo contra una paginación que no termina
	maxCuerpo         = 10 << 20 // 10 MiB por página
	timeoutPorDefecto = 15 * time.Second
)

// ClienteMotive consulta GET /v3/vehicle_locations (polling, DEC-159 #3). La API
// key viaja solo en la cabecera X-API-Key: nunca se escribe en errores, logs ni
// en la representación textual del cliente. No reintenta: el worker de polling
// vuelve a consultar en su siguiente ciclo.
type ClienteMotive struct {
	base   string
	apiKey string
	http   *http.Client
}

// NuevoClienteMotive valida la configuración. baseURL vacío usa BaseURLMotive;
// hc nil usa un cliente con timeout de 15 s por solicitud.
func NuevoClienteMotive(apiKey, baseURL string, hc *http.Client) (*ClienteMotive, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, errors.New("ingest: motive: falta la API key")
	}
	if baseURL == "" {
		baseURL = BaseURLMotive
	}
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, errors.New("ingest: motive: la URL base no es una URL http(s) válida")
	}
	if hc == nil {
		hc = &http.Client{Timeout: timeoutPorDefecto}
	}
	return &ClienteMotive{base: strings.TrimRight(baseURL, "/"), apiKey: apiKey, http: hc}, nil
}

// String evita que %v o %+v del cliente expongan la API key.
func (c *ClienteMotive) String() string { return "ClienteMotive{base: " + c.base + "}" }

// ErrPaginacionIncompleta indica que la paginación terminó (página vacía) antes de
// cubrir pagination.total: la flota leída está incompleta. Posiciones devuelve junto
// con ella lo leído hasta ese punto, para que se registre, pero el ciclo no debe
// darse por exitoso.
var ErrPaginacionIncompleta = errors.New("ingest: motive: la paginación terminó antes de cubrir pagination.total")

// Posiciones recorre todas las páginas (per_page=100) y devuelve las posiciones
// normalizadas y los vehículos omitidos por datos inválidos. Termina en la
// primera página sin vehículos o cuando los vehículos vistos (válidos y omitidos)
// alcanzan pagination.total. Un vehículo inválido no descarta lo acumulado.
//
// Si una página vacía llega antes de cubrir pagination.total devuelve lo leído y
// ErrPaginacionIncompleta. Si Motive no manda pagination.total (o es 0) no hay con
// qué comparar: la página vacía cierra el recorrido con éxito, como siempre.
func (c *ClienteMotive) Posiciones(ctx context.Context) ([]PosicionNormalizada, Omitidas, error) {
	var todas []PosicionNormalizada
	var omitidas Omitidas
	vistos, total := 0, 0
	for pagina := 1; pagina <= maxPaginas; pagina++ {
		cuerpo, err := c.obtener(ctx, pagina)
		if err != nil {
			return nil, Omitidas{}, err
		}
		posiciones, om, err := ParsePolling(cuerpo)
		if err != nil {
			return nil, Omitidas{}, fmt.Errorf("página %d: %w", pagina, err)
		}
		var sobre struct {
			Pagination *paginacionPolling `json:"pagination"`
		}
		// El cuerpo ya se parseó completo arriba; este decode solo lee pagination.
		_ = json.Unmarshal(cuerpo, &sobre)
		if sobre.Pagination != nil && sobre.Pagination.Total > 0 {
			total = sobre.Pagination.Total
		}
		enPagina := len(posiciones) + om.Total()
		if enPagina == 0 {
			if total > 0 && vistos < total {
				return todas, omitidas, fmt.Errorf("%w: %d de %d vehículos", ErrPaginacionIncompleta, vistos, total)
			}
			return todas, omitidas, nil
		}
		todas = append(todas, posiciones...)
		omitidas = omitidas.Sumar(om)
		vistos += enPagina
		if total > 0 && vistos >= total {
			return todas, omitidas, nil
		}
	}
	return nil, Omitidas{}, fmt.Errorf("ingest: motive: la paginación superó %d páginas", maxPaginas)
}

// obtener pide una página. Los errores solo llevan el código HTTP o la causa de
// red sin URL: nunca cabeceras, cuerpo de respuesta ni la key.
func (c *ClienteMotive) obtener(ctx context.Context, pagina int) ([]byte, error) {
	q := url.Values{"per_page": {strconv.Itoa(porPagina)}, "page_no": {strconv.Itoa(pagina)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+rutaUbicaciones+"?"+q.Encode(), nil)
	if err != nil {
		return nil, errors.New("ingest: motive: no se pudo armar la solicitud")
	}
	req.Header.Set(cabeceraAPIKey, c.apiKey)
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // *url.Error trae la URL completa; se descarta
		}
		return nil, fmt.Errorf("ingest: motive: solicitud fallida: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("ingest: motive: respuesta HTTP %d", resp.StatusCode)
	}
	cuerpo, err := io.ReadAll(io.LimitReader(resp.Body, maxCuerpo+1))
	if err != nil {
		return nil, fmt.Errorf("ingest: motive: lectura de la respuesta: %w", err)
	}
	if len(cuerpo) > maxCuerpo {
		return nil, errors.New("ingest: motive: la respuesta excede el tamaño máximo")
	}
	return cuerpo, nil
}
