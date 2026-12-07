// Package migrations expone las migraciones SQL del esquema procesamiento como
// un embed.FS. La raíz de composición o el bootstrap de despliegue las aplica
// con platform-go/migrate y una credencial administrativa (DEC-096): el
// servicio no porta privilegios de CREATE SCHEMA ni CREATE ROLE.
package migrations

import (
	"embed"

	"github.com/AI27-Tech/pf-pkg-platform-go/migrate"
)

const (
	// Esquema es el schema propio del módulo procesamiento.
	Esquema = "procesamiento"
	// Rol es el rol de base de datos del módulo (I1: un pool por rol).
	Rol = "op_procesamiento"
)

// FS contiene los .sql ordenados por nombre: 0001 crea estructura, 0002 fija
// los privilegios mínimos, 0003 la proyección de viajes, 0004 abre el UPDATE
// por columna de unidad_id y gps_id en la serie (DT-38), 0005 las copias del
// enlace y del roster (E2-T12), 0006 sus grants, 0007 retira dispositivo_gps y 0008 agrega la dirección
// de la posición (E2-T13) y 0009 los parámetros, el estado de sin_senal y el outbox (E2-T14); el resto no se reescribe.
//
//go:embed procesamiento/*.sql
var FS embed.FS

// Modulo describe la unidad de migración de procesamiento para migrate.Aplicar.
func Modulo() migrate.Modulo {
	return migrate.Modulo{
		Nombre: "procesamiento",
		Esquemas: []migrate.Esquema{
			{Nombre: Esquema, Rol: Rol, FS: FS, Dir: Esquema},
		},
	}
}
