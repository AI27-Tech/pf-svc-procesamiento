-- 0002_grants.sql — privilegio mínimo del rol op_procesamiento (E2-T7, I1).
--
-- DELETE solo existe en posicion, para la purga de 90 días. posicion_actual no
-- se borra: se reconstruye desde posicion. Ningún GRANT sale de este esquema.
--
-- Idempotente: reaplicar revoca y vuelve a otorgar el mismo estado. El REVOKE
-- se acota a las tablas que este archivo otorga: cada migración revoca solo lo
-- suyo, para no quitar los grants que otorgan otros archivos (0003).

REVOKE ALL ON procesamiento.dispositivo_gps, procesamiento.posicion, procesamiento.posicion_actual FROM op_procesamiento;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA procesamiento FROM op_procesamiento;

-- Correspondencia técnica: se registra y actualiza, nunca se borra.
GRANT SELECT, INSERT, UPDATE ON procesamiento.dispositivo_gps TO op_procesamiento;

-- Serie cruda: se inserta, se lee y se purga. Solo unidad_id y gps_id se
-- completan cuando eran NULL, por columna en 0004 (DT-38).
GRANT SELECT, INSERT, DELETE ON procesamiento.posicion TO op_procesamiento;

-- Estado vivo: se inserta y se actualiza si llega una muestra más reciente;
-- no se borra.
GRANT SELECT, INSERT, UPDATE ON procesamiento.posicion_actual TO op_procesamiento;
