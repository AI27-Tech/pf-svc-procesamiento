-- 0007_retirar_dispositivo_gps.sql — retira el respaldo de atribución por dispositivo.
--
-- La atribución es solo por enlace + unidad vigentes en located_at (E2-T12,
-- DEC-163). La tabla dispositivo_gps era la carga manual de la demo y ningún
-- código la lee ya. Sus grants (0002) se van con la tabla. Idempotente.
-- posicion.gps_id y posicion_actual.gps_id se conservan, nulos.

DROP TABLE IF EXISTS procesamiento.dispositivo_gps;
