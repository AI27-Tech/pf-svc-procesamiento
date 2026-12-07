-- 0008_direccion.sql — dirección legible de la posición y última muestra por
-- vehículo (E2-T13, DEC-165 #4 y #5).
--
-- direccion es la dirección que manda el proveedor con la posición. Es sensible
-- igual que las coordenadas: la lee solo la audiencia Interna y nunca va a logs.
-- Sin grants nuevos: no hay tabla ni función nuevas, y los privilegios de tabla
-- de 0002 (INSERT/UPDATE en posicion_actual, INSERT en posicion) cubren la columna.
-- La serie no recibe UPDATE de direccion: se escribe solo al insertar.
--
-- Aditiva e idempotente: reaplicar no duplica ni revierte nada.

ALTER TABLE procesamiento.posicion        ADD COLUMN IF NOT EXISTS direccion TEXT;
ALTER TABLE procesamiento.posicion_actual ADD COLUMN IF NOT EXISTS direccion TEXT;

-- Completa la dirección de posicion_actual (una fila por unidad: pocas) con la
-- que ya trae su payload (Motive: current_location.current_location). Solo llena
-- columnas vacías y solo cuando el valor es una cadena no vacía. El recorte es el
-- de strings.TrimSpace de ingest (espacio Unicode, no solo ' '), para que una
-- fila migrada y una nueva queden iguales.
--
-- NO se completa la serie `posicion`: reescribir 90 días de filas dentro de la
-- transacción única de la migración bloquea ingesta y lectura mientras dura.
-- La dirección de muestras viejas de la serie queda NULL; las nuevas la traen
-- desde la ingesta. Nada lee la dirección de la serie salvo la reposición de
-- posicion_actual, que copia la de la última muestra del vehículo.
UPDATE procesamiento.posicion_actual
   SET direccion = d.texto
  FROM (SELECT unidad_id,
               regexp_replace(payload #>> '{current_location,current_location}',
                 '^[\s\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+|[\s\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+$',
                 '', 'g') AS texto
          FROM procesamiento.posicion_actual
         WHERE direccion IS NULL
           AND jsonb_typeof(payload #> '{current_location,current_location}') = 'string') d
 WHERE posicion_actual.unidad_id = d.unidad_id AND d.texto <> '';

-- Última muestra de un vehículo (reponer la posición actual de una unidad).
CREATE INDEX IF NOT EXISTS posicion_vehiculo_located_idx
  ON procesamiento.posicion (fuente, vehicle_id, located_at DESC);
