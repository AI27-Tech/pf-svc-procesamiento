// Package procesamiento es el dueño de dispositivos, posiciones, estado vivo y
// traza del tracking (DEC-159). Recibe la señal ya normalizada por ingest y
// mantiene el estado vivo y la traza histórica. No habla con Motive ni con
// ningún proveedor: esa conversación es de ingest.
package procesamiento
