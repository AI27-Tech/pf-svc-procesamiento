# Sembrar el enlace y la unidad de prueba (local)

> La atribución sale del enlace de Motive (evento `enlace_motive.cambiado`, lo crea
> Catálogos) y del roster (`unidad.cambiada`, lo publica `operacion`), E2-T12 y
> DEC-163. La tabla `dispositivo_gps` se retiró (migración `0007`).

Sin un enlace y una unidad vigentes en el `located_at` de la muestra, la posición
se recibe y queda **no atribuida**. En una demo local sin `catalogos` ni `operacion`
publicando, se siembran `enlace_motive` y `unidad_estado` con una conexión admin.

**Este repo es público.** Los ids reales de Motive y de unidades NO se
commitean: se cargan en tu base local con variables de shell.

```bash
# Valores reales: solo en tu entorno local, nunca en el repo.
export VEHICULO_MOTIVE="<id de vehiculo en Motive>"     # vehicle_id del polling
export VEHICULO_ARGOS="<vehiculo_id del catálogo>"
export UNIDAD_ARGOS="<unidad_id de Argos>"

psql "$DB_ADMIN_URL" \
  -v vehicle_id="$VEHICULO_MOTIVE" -v vehiculo_id="$VEHICULO_ARGOS" -v unidad_id="$UNIDAD_ARGOS" <<'SQL'
INSERT INTO procesamiento.enlace_motive
  (enlace_id, fuente, vehicle_id, vehiculo_id, vigente_desde, causa, cambiado_en)
VALUES ('demo-' || :'vehicle_id', 'motive', :'vehicle_id', :'vehiculo_id', now() - interval '1 day', 'alta', now())
ON CONFLICT (enlace_id) DO NOTHING;
INSERT INTO procesamiento.unidad_estado (unidad_id, vehiculo_id, activa, cambiada_en)
VALUES (:'unidad_id', :'vehiculo_id', true, now() - interval '1 day')
ON CONFLICT (unidad_id, cambiada_en) DO NOTHING;
SQL
```

Repite por cada vehículo de la prueba. La unidad debe ser la misma `unidad_id` que
`operacion` publica en `viaje.asignado`; si no coincide, la posición queda sin
viaje. Una muestra con `located_at` anterior a `vigente_desde` queda sin unidad.
Lo sembrado así no pasa por el bus: las muestras ya guardadas sin unidad no se
completan solas (la reatribución corre al llegar el evento).

Comprobación (sin imprimir coordenadas):

```sql
SELECT vehicle_id, unidad_id, viaje_id IS NOT NULL AS con_viaje, count(*)
  FROM procesamiento.posicion GROUP BY 1, 2, 3;
```
