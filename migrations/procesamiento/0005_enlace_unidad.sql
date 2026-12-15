-- 0005_enlace_unidad.sql — copias propias del enlace de Motive y del roster, y
-- registro de los vehículos de Motive vistos (E2-T12, DEC-163 #15 y #16,
-- DEC-159 #16.13).
--
-- Son ESTADO, no serie: no entran a la purga de 90 días de `posicion`. Solo
-- identificadores y vigencias; sin FK a catalogos ni a operacion (I2). Los
-- grants van en 0006.
--
-- Aditiva e idempotente: reaplicar no duplica ni revierte nada.

-- ---------------------------------------------------------------------------
-- enlace_motive — una fila por vigencia (enlace_id), la de cambiado_en más
-- reciente (evento enlace_motive.cambiado). Vigencia = [vigente_desde,
-- vigente_hasta); vigente_hasta NULL = abierta.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS procesamiento.enlace_motive (
  enlace_id      TEXT PRIMARY KEY,
  fuente         TEXT NOT NULL,
  vehicle_id     TEXT NOT NULL,
  vehiculo_id    TEXT NOT NULL,
  vigente_desde  TIMESTAMPTZ NOT NULL,
  vigente_hasta  TIMESTAMPTZ,
  causa          TEXT NOT NULL,
  cambiado_en    TIMESTAMPTZ NOT NULL
);

-- Resolución por (fuente, vehicle_id) en el instante de la muestra.
CREATE INDEX IF NOT EXISTS enlace_motive_vehicle_idx
  ON procesamiento.enlace_motive (fuente, vehicle_id, vigente_desde DESC);
-- Reatribución: qué vehículos de Motive están enlazados a un vehículo del catálogo.
CREATE INDEX IF NOT EXISTS enlace_motive_vehiculo_idx
  ON procesamiento.enlace_motive (vehiculo_id);

-- ---------------------------------------------------------------------------
-- unidad_estado — SECUENCIA de estados de cada unidad (evento unidad.cambiada),
-- no solo el último: una muestra tardía se atribuye por su located_at.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS procesamiento.unidad_estado (
  unidad_id    TEXT NOT NULL,
  vehiculo_id  TEXT NOT NULL,
  activa       BOOLEAN NOT NULL,
  cambiada_en  TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (unidad_id, cambiada_en)
);

CREATE INDEX IF NOT EXISTS unidad_estado_vehiculo_idx
  ON procesamiento.unidad_estado (vehiculo_id);

-- ---------------------------------------------------------------------------
-- vehiculo_visto — vehículos de Motive de los que tracking recibió al menos una
-- muestra, con su número económico y VIN. Alimenta la lista «sin enlazar»
-- (DEC-163 #15) sin leer el payload ni depender de la purga de la serie. Las
-- marcas son received_at de Argos.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS procesamiento.vehiculo_visto (
  fuente              TEXT NOT NULL,
  vehicle_id          TEXT NOT NULL,
  number              TEXT,
  vin                 TEXT,
  primera_muestra_en  TIMESTAMPTZ NOT NULL,
  ultima_muestra_en   TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (fuente, vehicle_id)
);

-- Reatribución: muestras guardadas sin unidad, por vehículo y tiempo.
CREATE INDEX IF NOT EXISTS posicion_sin_unidad_idx
  ON procesamiento.posicion (fuente, vehicle_id, located_at) WHERE unidad_id IS NULL;

-- ---------------------------------------------------------------------------
-- unidad_en — unidad vigente de una muestra de Motive en el instante p_t
-- (located_at). Una sola definición para la muestra nueva y para la
-- reatribución en bloque.
--
--  1. Enlace de (fuente, vehicle_id) en p_t: intervalo [vigente_desde,
--     vigente_hasta). Con traslape (llegada desordenada) gana el vigente_desde
--     más reciente.
--  2. Unidad: de cada unidad, su estado más reciente con cambiada_en <= p_t;
--     cuenta si tiene ese vehiculo_id y activa. Empate: cambiada_en más
--     reciente y luego unidad_id mayor.
-- Sin enlace o sin estado anterior a p_t devuelve NULL: no se adivina.
--
-- Es plpgsql y no LANGUAGE sql a propósito. Una función SQL escalar con FROM no
-- se incrusta en la consulta que la llama, y PostgreSQL 17 vuelve a analizar y
-- planear su cuerpo en cada llamada; plpgsql guarda el plan por conexión. En 17,
-- con el mismo cuerpo, una llamada suelta (mapa, canal, ingesta) cuesta menos de
-- la mitad; en bloque (Barrer, reatribución) no cambia. En 18 la ganancia
-- desaparece (DEC-176 #3). plpgsql solo valida la sintaxis al crearse: una
-- columna renombrada en otra migración rompe la función en su primer uso, no en
-- el bootstrap; las pruebas de integración la ejercitan.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION procesamiento.unidad_en(p_fuente TEXT, p_vehicle_id TEXT, p_t TIMESTAMPTZ)
RETURNS TEXT
LANGUAGE plpgsql STABLE
AS $$
BEGIN
  RETURN (
    WITH e AS (
      SELECT vehiculo_id FROM procesamiento.enlace_motive
       WHERE fuente = p_fuente AND vehicle_id = p_vehicle_id
         AND vigente_desde <= p_t AND (vigente_hasta IS NULL OR p_t < vigente_hasta)
       ORDER BY vigente_desde DESC, enlace_id DESC
       LIMIT 1)
    SELECT u.unidad_id FROM (
      SELECT DISTINCT ON (s.unidad_id) s.unidad_id, s.vehiculo_id, s.activa, s.cambiada_en
        FROM procesamiento.unidad_estado s
       WHERE s.cambiada_en <= p_t
         AND s.unidad_id IN (SELECT x.unidad_id FROM procesamiento.unidad_estado x
                              WHERE x.vehiculo_id = (SELECT vehiculo_id FROM e))
       ORDER BY s.unidad_id, s.cambiada_en DESC) u
     WHERE u.vehiculo_id = (SELECT vehiculo_id FROM e) AND u.activa
     ORDER BY u.cambiada_en DESC, u.unidad_id DESC
     LIMIT 1
  );
END
$$;
