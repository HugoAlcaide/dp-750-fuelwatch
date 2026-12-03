-- Bloque B: gobierno y seguridad (catalogo fuelwatch). Ejecutar por partes en el SQL editor como admin.
-- Sustituir `analistas_madrid` por el email de la segunda identidad si Free Edition no permite crear grupos.

-- 0. ANTES del row filter: fila del admin en la tabla de mapeo (si no, el job deja de ver filas de la fact).
--    A mano, NO versionar los emails:
--    INSERT INTO fuelwatch.ops.acl_ccaa VALUES ('<email_admin>', '*'), ('<email_analista>', '13');

-- 1. Privilegios minimos para el analista
GRANT USE CATALOG ON CATALOG fuelwatch TO `analistas_madrid`;
GRANT USE SCHEMA ON SCHEMA fuelwatch.gold TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.fct_precio_diario TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.mart_precio_diario_ccaa TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.dim_producto TO `analistas_madrid`;
GRANT SELECT ON TABLE fuelwatch.gold.dim_fecha TO `analistas_madrid`;
SHOW GRANTS ON SCHEMA fuelwatch.gold;
SHOW GRANTS ON TABLE fuelwatch.gold.fct_precio_diario;
-- Evidencia B_02: como analista -> SELECT * FROM fuelwatch.bronze.brz_precios_raw LIMIT 1;  (error de permisos)
-- Despues, demostrar la revocacion:
REVOKE SELECT ON TABLE fuelwatch.gold.dim_producto FROM `analistas_madrid`;

-- 2. Row filter por CCAA con tabla de mapeo (funciona con o sin grupos)
CREATE OR REPLACE FUNCTION fuelwatch.gold.rf_ccaa(p_id_ccaa STRING)
RETURNS BOOLEAN
COMMENT 'Row filter: el usuario ve las CCAA que tiene en ops.acl_ccaa (* = todas).'
RETURN EXISTS (
  SELECT 1 FROM fuelwatch.ops.acl_ccaa a
  WHERE a.principal = current_user() AND (a.id_ccaa = '*' OR a.id_ccaa = p_id_ccaa)
);
-- VERIFICAR: si el analista necesita SELECT sobre ops.acl_ccaa para que el filtro se evalue.
-- GRANT USE SCHEMA ON SCHEMA fuelwatch.ops TO `analistas_madrid`;
-- GRANT SELECT ON TABLE fuelwatch.ops.acl_ccaa TO `analistas_madrid`;
GRANT EXECUTE ON FUNCTION fuelwatch.gold.rf_ccaa TO `analistas_madrid`;

ALTER TABLE fuelwatch.gold.fct_precio_diario SET ROW FILTER fuelwatch.gold.rf_ccaa ON (id_ccaa);
ALTER TABLE fuelwatch.gold.mart_precio_diario_ccaa SET ROW FILTER fuelwatch.gold.rf_ccaa ON (id_ccaa);

-- Evidencia B_03: misma consulta con las dos identidades (admin ve 19 CCAA; analista solo la 13)
SELECT id_ccaa, count(*) AS filas FROM fuelwatch.gold.fct_precio_diario GROUP BY id_ccaa ORDER BY id_ccaa;

-- Si MERGE / INSERT OVERWRITE fallan sobre tablas con row filter (VERIFICAR relanzando el job):
-- ALTER TABLE fuelwatch.gold.fct_precio_diario DROP ROW FILTER;
-- y usar en su lugar una vista dinamica:
-- CREATE OR REPLACE VIEW fuelwatch.gold.vw_precios_region AS
-- SELECT * FROM fuelwatch.gold.fct_precio_diario f
-- WHERE EXISTS (SELECT 1 FROM fuelwatch.ops.acl_ccaa a
--               WHERE a.principal = current_user() AND (a.id_ccaa = '*' OR a.id_ccaa = f.id_ccaa));

-- 3. Metadatos y gobierno (el notebook 03 aplica tags y comentarios a todas las tablas)
ALTER TABLE fuelwatch.gold.fct_precio_diario SET TAGS ('capa'='gold','dominio'='energia','fuente'='MITECO','licencia'='datos_abiertos');
COMMENT ON TABLE fuelwatch.gold.fct_precio_diario IS 'Precio diario por estacion y producto (EUR/l o EUR/kg segun dim_producto).';
ALTER TABLE fuelwatch.gold.fct_precio_diario ALTER COLUMN precio COMMENT 'Precio de venta al publico. Unidad en dim_producto.unidad';
DESCRIBE TABLE EXTENDED fuelwatch.gold.fct_precio_diario;
SELECT * FROM fuelwatch.information_schema.table_tags WHERE schema_name = 'gold';
