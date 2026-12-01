# CHANGELOG — pf-svc-procesamiento

## 2026:12:01 17:24

**Resumen:** Scaffolding inicial del desplegable tracking (DEC-159): arranque standalone, módulos ingest y procesamiento, y tooling de CI/PR.

**Cambios:**
- Se creó el arranque standalone `cmd/tracking` (I5): `config.Load()` sin variables requeridas, logger slog JSON, `observability.Init` con warn si falla, `server.New`, `srv.MarkReady()` y `srv.Start(ctx)`.
- Se crearon los paquetes `ingest` (normaliza la señal sin interpretarla) y `procesamiento` (dueño de dispositivos, posiciones, estado vivo y traza) solo con documentación.
- Se fijó el módulo `github.com/AI27-Tech/pf-svc-procesamiento` con Go 1.27 y `pf-pkg-platform-go v0.1.9`.
- Se agregaron README, .gitignore, regla de CHANGELOG, plantilla de PR y workflows de CI y promoción.

**Archivos modificados:**
- `cmd/tracking/main.go`
- `ingest/doc.go`
- `procesamiento/doc.go`
- `go.mod`
- `go.sum`
- `.gitignore`
- `README.md`
- `CHANGELOG.md`
- `.kiro/steering/changelog.md`
- `.github/pull_request_template.md`
- `.github/workflows/ci.yml`
- `.github/workflows/promotion-pr-dq.yml`
- `.github/workflows/promotion-pr-qm.yml`
