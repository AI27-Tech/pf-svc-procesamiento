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

-- Completa la dirección de las muestras guardadas antes de esta columna con la
-- que ya traen en su payload (Motive: current_location.current_location). Solo
-- llena columnas vacías y solo cuando el valor es una cadena no vacía; las
-- filas nuevas la traen desde la ingesta.
UPDATE procesamiento.posicion
   SET direccion = btrim(payload #>> '{current_location,current_location}')
 WHERE direccion IS NULL
   AND jsonb_typeof(payload #> '{current_location,current_location}') = 'string'
   AND btrim(payload #>> '{current_location,current_location}') <> '';

UPDATE procesamiento.posicion_actual
   SET direccion = btrim(payload #>> '{current_location,current_location}')
 WHERE direccion IS NULL
   AND jsonb_typeof(payload #> '{current_location,current_location}') = 'string'
   AND btrim(payload #>> '{current_location,current_location}') <> '';

-- Última muestra de un vehículo (reponer la posición actual de una unidad).
CREATE INDEX IF NOT EXISTS posicion_vehiculo_located_idx
  ON procesamiento.posicion (fuente, vehicle_id, located_at DESC);
