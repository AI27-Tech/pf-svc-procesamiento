# pf-svc-procesamiento

Desplegable **`tracking`** de AI27 (DEC-159): recibe la señal de GPS de los
proveedores y mantiene el estado vivo y la traza de las unidades. El primer
incremento integra **solo Motive**; la recepción de la señal (API REST y
webhooks) sale de la cuenta de Motive de AI27 (DEC-151, DEC-153).

**Todavía no hay lógica de negocio.** Este repo es el scaffolding mínimo del
desplegable: el arranque standalone y los dos módulos como paquetes con su
documentación. Sin DB, sin migraciones, sin Dockerfile y sin Makefile.

## Estructura

| Ruta | Qué es |
|---|---|
| `cmd/tracking` | Arranque standalone del desplegable (I5): sirve `/health` y `/ready` |
| `ingest` | Normaliza la señal sin interpretarla; no es dueño de posiciones |
| `procesamiento` | Dueño de dispositivos, posiciones, estado vivo y traza; no habla con Motive |

## Correr local (standalone, I5)

```bash
SERVICE_NAME=tracking HTTP_ADDR=:8080 go run ./cmd/tracking

curl localhost:8080/health   # {"status":"ok"}
curl localhost:8080/ready    # {"status":"ok"}
```

## Ramas

`pf-proc-m` (main) / `pf-proc-d` (desarrollo) / `pf-proc-q` (QA), según
`docs/arquitectura/repo-convention.md`. El trabajo entra por rama `feat/`,
`fix/` o `chore/` con PR hacia `pf-proc-d`.

## Repo público

Este repositorio es **público**: no se commitean secretos, credenciales,
cadenas de conexión ni payloads reales de Motive (ni de ningún proveedor).
Los ejemplos y pruebas usan datos ficticios.
