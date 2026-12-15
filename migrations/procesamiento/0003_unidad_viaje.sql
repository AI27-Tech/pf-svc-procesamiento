-- 0003_unidad_viaje.sql — proyección de asignación y estado del viaje
-- (DEC-159 #6/#7, E2-T9, E2 §3.2).
--
-- Responde "dado un unidad_id, ¿qué viaje vigente tiene y de qué cliente?" sin
-- consultar a operacion por cada posición. Solo identificadores: viaje_id,
-- cliente_id y unidades_ids vienen de los eventos viaje.*; no hay FK a otros
-- esquemas (I2). El cliente sale de viaje.creado, nunca del roster de la unidad.
--
-- Idempotente: reaplicar no duplica ni revierte nada.

CREATE TABLE IF NOT EXISTS procesamiento.unidad_viaje (
  viaje_id     TEXT PRIMARY KEY,
  cliente_id   TEXT NOT NULL,
  estado       TEXT NOT NULL,
  -- Escolta vigente completa; asignado y reasignado la reemplazan, no la suman.
  unidades_ids TEXT[] NOT NULL DEFAULT '{}',
  creado_en    TIMESTAMPTZ NOT NULL,
  estado_en    TIMESTAMPTZ NOT NULL,
  -- Última asignación o reasignación; NULL mientras el viaje no tiene escolta.
  escolta_en   TIMESTAMPTZ,
  -- Marca de asignación por unidad {"unidad_id": "RFC3339"}: la de viaje.asignado
  -- (asignada_en) o la de la reasignación que la incorporó. Una unidad que
  -- permanece tras reasignar conserva la suya. Desempata dos viajes en curso.
  asignada_en  JSONB NOT NULL DEFAULT '{}'
);

-- Búsqueda por unidad: unidad_id = ANY(unidades_ids).
CREATE INDEX IF NOT EXISTS unidad_viaje_unidades_idx
  ON procesamiento.unidad_viaje USING GIN (unidades_ids);

-- Viajes en curso. La proyección conserva los viajes terminados, así que crece
-- con la historia; el viaje en curso de una unidad (ViajeEnCurso) y los viajes
-- que evalúa el detector de SIN_SENAL solo miran los que están en curso. Con este
-- índice parcial su costo depende de cuántos viajes hay en curso, no de cuántos
-- hubo. El predicado debe ser idéntico a estadosEnCursoSQL (asignacion.go), y
-- las consultas lo escriben literal para que también el plan genérico de la
-- sentencia preparada use el índice. Lo vigila
-- TestIndiceEnCursoCoincideConEstadosEnCurso.
-- Por el IF NOT EXISTS, editar este WHERE no cambia el índice en una base que ya
-- lo tiene: si cambian los estados en curso, el índice se renombra (o se borra y
-- se crea) en la misma migración.
CREATE INDEX IF NOT EXISTS unidad_viaje_en_curso_idx
  ON procesamiento.unidad_viaje (viaje_id)
  WHERE estado IN ('EN_EMBARQUE', 'EN_TRANSITO', 'EN_DESTINO', 'EN_DESCARGA');

-- Deduplicación del consumidor por evento_id (ADR 29 §1). La forma es la de
-- inbox.InboxDDL de platform-go, que escribe en `inbox_evento` sin calificar.
CREATE TABLE IF NOT EXISTS procesamiento.inbox_evento (
  evento_id    UUID        PRIMARY KEY,
  tipo         TEXT        NOT NULL,
  consumidor   TEXT        NOT NULL,
  procesado_en TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Privilegio mínimo (I1). Sin DELETE: un viaje terminal se conserva con su
-- estado; la proyección no se purga. El inbox solo se registra y se lee.
REVOKE ALL ON procesamiento.unidad_viaje FROM op_procesamiento;
REVOKE ALL ON procesamiento.inbox_evento FROM op_procesamiento;
GRANT SELECT, INSERT, UPDATE ON procesamiento.unidad_viaje TO op_procesamiento;
GRANT SELECT, INSERT ON procesamiento.inbox_evento TO op_procesamiento;
