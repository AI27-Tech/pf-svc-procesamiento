-- 0009_sin_senal.sql — alerta de pérdida de señal (E2-T14, DEC-166, contratos
-- tracer.55): copia de los parámetros de Catálogos, último evento por viaje y
-- outbox propia de procesamiento (hasta hoy solo consumía).
--
-- Sin FK a otros esquemas (I2). Grants al final, sin DELETE salvo en
-- sin_senal_viaje (el estado de un viaje terminal se descarta).
--
-- Aditiva e idempotente: reaplicar no duplica ni revierte nada.

-- parametro.cambiado: un valor por nombre (frescura_posicion, alerta_sin_senal).
-- Se guarda con su cambiado_en en la misma tx que el inbox; un evento con
-- cambiado_en anterior al guardado se descarta. Sin fila, rige el valor inicial.
CREATE TABLE IF NOT EXISTS procesamiento.parametro (
  nombre         TEXT PRIMARY KEY,
  valor_segundos INTEGER     NOT NULL CHECK (valor_segundos > 0),
  cambiado_en    TIMESTAMPTZ NOT NULL
);

-- Último sin_senal.* publicado por viaje. Se escribe en la MISMA tx que su fila
-- de outbox: o están los dos o no está ninguno.
--   tipo / instante / unidades_ids: el último evento publicado (detectado_en o
--     recuperado_en, y las unidades que llevó).
--   ultimo_recuperado_en: piso de detectado_en del ciclo siguiente (+1 µs); NULL
--     si el viaje nunca se recuperó.
--   unidades_sin_senal: las unidades sin señal en la evaluación anterior, solo
--     útil con tipo = 'sin_senal.detectado'; son las que lleva el recuperado.
CREATE TABLE IF NOT EXISTS procesamiento.sin_senal_viaje (
  viaje_id             TEXT PRIMARY KEY,
  tipo                 TEXT        NOT NULL CHECK (tipo IN ('sin_senal.detectado', 'sin_senal.recuperado')),
  instante             TIMESTAMPTZ NOT NULL,
  unidades_ids         TEXT[]      NOT NULL,
  ultimo_recuperado_en TIMESTAMPTZ,
  unidades_sin_senal   TEXT[]      NOT NULL DEFAULT '{}'
);

-- Forma de outbox.OutboxDDL de platform-go. El relay la consulta sin calificar:
-- cmd/migrate fija el search_path del rol.
CREATE TABLE IF NOT EXISTS procesamiento.outbox (
  id            BIGSERIAL   PRIMARY KEY,
  evento_id     UUID        NOT NULL UNIQUE,
  tipo          TEXT        NOT NULL,
  version       INT         NOT NULL DEFAULT 1,
  agregado_id   TEXT        NOT NULL,
  sensibilidad  TEXT        NOT NULL DEFAULT 'amplia',
  ocurrido_en   TIMESTAMPTZ NOT NULL,
  payload       JSONB       NOT NULL,
  trace_context JSONB       NOT NULL DEFAULT '{}'::jsonb,
  publicado     BOOLEAN     NOT NULL DEFAULT false,
  publicado_en  TIMESTAMPTZ,
  creado_en     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS outbox_pendientes_idx
  ON procesamiento.outbox (creado_en) WHERE publicado = false;

REVOKE ALL ON procesamiento.parametro, procesamiento.sin_senal_viaje, procesamiento.outbox FROM op_procesamiento;
REVOKE ALL ON SEQUENCE procesamiento.outbox_id_seq FROM op_procesamiento;

GRANT SELECT, INSERT, UPDATE ON procesamiento.parametro TO op_procesamiento;
GRANT SELECT, INSERT, UPDATE, DELETE ON procesamiento.sin_senal_viaje TO op_procesamiento;
-- El publicador inserta; el relay lee y marca publicado.
GRANT SELECT, INSERT, UPDATE ON procesamiento.outbox TO op_procesamiento;
GRANT USAGE ON SEQUENCE procesamiento.outbox_id_seq TO op_procesamiento;
