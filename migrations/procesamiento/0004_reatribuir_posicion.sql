-- 0004_reatribuir_posicion.sql — reatribución de una muestra repetida (DT-38).
--
-- Una muestra guardada sin unidad (la correspondencia en dispositivo_gps se
-- cargó después) se completa cuando el polling la reenvía. La serie cruda sigue
-- sin reescribirse: el rol solo puede actualizar las dos columnas que son un
-- hecho técnico de recepción. viaje_id y cliente_id de la serie no se tocan.
--
-- Idempotente. Va después de 0002, que revoca todo sobre posicion en cada corrida.

GRANT UPDATE (unidad_id, gps_id) ON procesamiento.posicion TO op_procesamiento;
