-- 0001_init.sql — estructura del módulo procesamiento (DEC-159, E2-T7).
--
-- Registro técnico de recepción y serie de posiciones. No es catálogo de
-- negocio: gps_id, vehiculo_id y unidad_id son referencias por identificador,
-- sin FK a catalogos ni a operacion (I2, sin aristas entre módulos).
--
-- Retención: 90 días de la serie cruda anclados en received_at (DEC-159 #9).
-- El ancla se fija en received_at porque es el instante que controla Argos;
-- located_at lo reporta el proveedor y puede venir atrasado.

CREATE SCHEMA IF NOT EXISTS procesamiento;

-- Rol de aplicación del módulo. LOGIN para que el pool se conecte con él.
-- No es dueño del esquema: los privilegios se otorgan en 0002.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'op_procesamiento') THEN
    CREATE ROLE op_procesamiento LOGIN;
  END IF;
END
$$;

GRANT USAGE ON SCHEMA procesamiento TO op_procesamiento;

-- ---------------------------------------------------------------------------
-- dispositivo_gps — proyección técnica de recepción (no es catálogo).
-- Único por (fuente, vehicle_id): un vehículo del proveedor se registra una vez.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS procesamiento.dispositivo_gps (
  fuente            TEXT NOT NULL,
  vehicle_id        TEXT NOT NULL,
  gps_id            TEXT,
  vehiculo_id       TEXT,
  unidad_id         TEXT,
  vin               TEXT NOT NULL,
  number            TEXT NOT NULL,
  estado_recepcion  TEXT NOT NULL,
  PRIMARY KEY (fuente, vehicle_id)
);

-- ---------------------------------------------------------------------------
-- posicion — serie cruda de posiciones normalizadas. La dedup_key es la
-- identidad de la muestra: deduplicar es no insertar dos veces la misma llave.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS procesamiento.posicion (
  dedup_key        TEXT PRIMARY KEY,
  fuente           TEXT NOT NULL,
  objeto           TEXT NOT NULL,
  vehicle_id       TEXT NOT NULL,
  gps_id           TEXT,
  unidad_id        TEXT,
  viaje_id         TEXT,
  cliente_id       TEXT,
  lat              DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
  lon              DOUBLE PRECISION NOT NULL CHECK (lon BETWEEN -180 AND 180),
  located_at       TIMESTAMPTZ NOT NULL,
  received_at      TIMESTAMPTZ NOT NULL,
  rumbo            DOUBLE PRECISION,
  velocidad        DOUBLE PRECISION,
  estado_vehiculo  TEXT,
  payload          JSONB NOT NULL
);

-- La purga borra por received_at < corte; el índice sostiene esa operación.
CREATE INDEX IF NOT EXISTS posicion_received_at_idx
  ON procesamiento.posicion (received_at);

-- ---------------------------------------------------------------------------
-- posicion_actual — última posición por unidad. Es una proyección derivada:
-- se reconstruye desde posicion y solo avanza si located_at es más reciente.
-- No tiene FK a posicion para que la purga no la bloquee ni la borre.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS procesamiento.posicion_actual (
  unidad_id        TEXT PRIMARY KEY,
  fuente           TEXT NOT NULL,
  objeto           TEXT NOT NULL,
  vehicle_id       TEXT NOT NULL,
  gps_id           TEXT,
  viaje_id         TEXT,
  cliente_id       TEXT,
  lat              DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
  lon              DOUBLE PRECISION NOT NULL CHECK (lon BETWEEN -180 AND 180),
  located_at       TIMESTAMPTZ NOT NULL,
  received_at      TIMESTAMPTZ NOT NULL,
  rumbo            DOUBLE PRECISION,
  velocidad        DOUBLE PRECISION,
  estado_vehiculo  TEXT,
  payload          JSONB NOT NULL,
  dedup_key        TEXT NOT NULL
);
