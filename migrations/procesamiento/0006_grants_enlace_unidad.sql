-- 0006_grants_enlace_unidad.sql — privilegio mínimo de lo nuevo en 0005 (E2-T12, I1).
--
-- Sin DELETE: son estado (no entran a la purga de posicion) y se conservan.
-- unidad_estado solo se inserta: un estado ya guardado no se reescribe.
-- Idempotente. El REVOKE se acota a lo que este archivo otorga, para no quitar
-- los grants de 0002, 0003 y 0004.

REVOKE ALL ON procesamiento.enlace_motive, procesamiento.unidad_estado, procesamiento.vehiculo_visto FROM op_procesamiento;
REVOKE ALL ON FUNCTION procesamiento.unidad_en(TEXT, TEXT, TIMESTAMPTZ) FROM PUBLIC, op_procesamiento;

-- enlace_motive: una fila por enlace_id; se reemplaza por una de cambiado_en más reciente.
GRANT SELECT, INSERT, UPDATE ON procesamiento.enlace_motive TO op_procesamiento;
GRANT SELECT, INSERT ON procesamiento.unidad_estado TO op_procesamiento;
GRANT SELECT, INSERT, UPDATE ON procesamiento.vehiculo_visto TO op_procesamiento;
GRANT EXECUTE ON FUNCTION procesamiento.unidad_en(TEXT, TEXT, TIMESTAMPTZ) TO op_procesamiento;
