# Cargar la correspondencia de prueba (local)

> **Transitorio (E2-T12, DEC-163).** La atribución ahora sale del enlace que se
> crea en Catálogos (evento `enlace_motive.cambiado`) y del roster (`unidad.cambiada`).
> Esta carga manual solo vale para un vehículo de Motive que NUNCA ha tenido un
> enlace; con cualquier enlace, vigente o cerrado, se ignora. Se retira cuando todos
> los vehículos de Motive estén enlazados.

Para atribuir posiciones, sin enlace, cada vehículo de Motive necesita una fila en
`procesamiento.dispositivo_gps` con su `unidad_id` de Argos (DEC-159 #7). Sin esa
fila, o con `unidad_id` nulo, la posición se recibe y queda **no atribuida**.

**Este repo es público.** Los ids reales de Motive y de unidades NO se
commitean: se cargan en tu base local con variables de shell o un archivo fuera
del repo.

```bash
# Valores reales: solo en tu entorno local, nunca en el repo.
export VEHICULO_MOTIVE="<id de vehiculo en Motive>"     # vehicle_id del polling
export UNIDAD_ARGOS="<unidad_id de Argos>"

psql "$DB_ADMIN_URL" \
  -v fuente=motive -v vehicle_id="$VEHICULO_MOTIVE" -v unidad_id="$UNIDAD_ARGOS" \
  -v vin="<vin o texto>" -v number="<number o texto>" <<'SQL'
INSERT INTO procesamiento.dispositivo_gps
  (fuente, vehicle_id, unidad_id, vin, number, estado_recepcion)
VALUES (:'fuente', :'vehicle_id', :'unidad_id', :'vin', :'number', 'activo')
ON CONFLICT (fuente, vehicle_id) DO UPDATE SET
  unidad_id = EXCLUDED.unidad_id,
  vin = EXCLUDED.vin,
  number = EXCLUDED.number,
  estado_recepcion = EXCLUDED.estado_recepcion;
SQL
```

Repite por cada vehículo de la prueba. El rol `op_procesamiento` también puede
ejecutar este `INSERT/UPDATE` (tiene esos privilegios sobre `dispositivo_gps`).
La unidad debe ser la misma `unidad_id` que `operacion` publica en
`viaje.asignado`; si no coincide, la posición queda sin viaje.

Comprobación (sin imprimir coordenadas):

```sql
SELECT vehicle_id, unidad_id, viaje_id IS NOT NULL AS con_viaje, count(*)
  FROM procesamiento.posicion GROUP BY 1, 2, 3;
```
