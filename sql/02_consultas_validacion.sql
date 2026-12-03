-- Consultas de validacion de FuelWatch ES (catalogo literal: fuelwatch).
-- Ejecutar en el SQL editor (warehouse serverless). Formato: -- V0n: <que demuestra> | evidencia: <Bloque>

-- V01: reconciliacion por fecha landing -> bronze -> silver/cuarentena -> gold | evidencia: C, E
SELECT b.fecha, b.filas_bronze, c.candidatos, s.validos, q.rechazados, f.filas_fact
FROM (SELECT fecha, count(*) filas_bronze FROM fuelwatch.bronze.brz_precios_raw GROUP BY fecha) b
LEFT JOIN (SELECT fecha, count(*) candidatos FROM fuelwatch.silver.slv_precios_candidatos GROUP BY fecha) c USING (fecha)
LEFT JOIN (SELECT fecha, count(*) validos FROM fuelwatch.silver.slv_precios GROUP BY fecha) s USING (fecha)
LEFT JOIN (SELECT fecha, count(*) rechazados FROM fuelwatch.ops.qr_precios_rechazados GROUP BY fecha) q USING (fecha)
LEFT JOIN (SELECT fecha, count(*) filas_fact FROM fuelwatch.gold.fct_precio_diario GROUP BY fecha) f USING (fecha)
ORDER BY b.fecha;

-- V02: unicidad de la clave de negocio (filas = claves) | evidencia: D
SELECT count(*) AS filas, count(DISTINCT id_estacion, id_producto, fecha) AS claves
FROM fuelwatch.gold.fct_precio_diario;

-- V03: metricas de cada MERGE (Carga 1 vs Carga 2) | evidencia: D
DESCRIBE HISTORY fuelwatch.gold.fct_precio_diario;

-- V04: time travel, filas por fecha en la version de la Carga 1 vs ahora | evidencia: D
-- Sustituir {version_carga1} por la version del primer MERGE de V03.
SELECT 'carga1' AS foto, fecha, count(*) AS filas FROM fuelwatch.gold.fct_precio_diario VERSION AS OF {version_carga1} GROUP BY fecha
UNION ALL
SELECT 'actual', fecha, count(*) FROM fuelwatch.gold.fct_precio_diario GROUP BY fecha
ORDER BY fecha, foto;

-- V05: SCD2 de la estacion inyectada (data/inyeccion/expected_carga2.json -> scd2.id_estacion = 4325) | evidencia: D
SELECT id_estacion, rotulo, valido_desde, valido_hasta, es_actual
FROM fuelwatch.gold.dim_estacion WHERE id_estacion = '4325' ORDER BY valido_desde;

-- V06: integridad SCD2, 1 vigente por estacion y sin solapes (las dos deben devolver 0 filas) | evidencia: D
SELECT id_estacion FROM fuelwatch.gold.dim_estacion
GROUP BY id_estacion HAVING sum(CASE WHEN es_actual THEN 1 ELSE 0 END) <> 1;
SELECT a.id_estacion FROM fuelwatch.gold.dim_estacion a JOIN fuelwatch.gold.dim_estacion b
  ON a.id_estacion = b.id_estacion AND a.sk_estacion < b.sk_estacion
 AND a.valido_desde <= coalesce(b.valido_hasta, DATE'9999-12-31')
 AND b.valido_desde <= coalesce(a.valido_hasta, DATE'9999-12-31');

-- V07: cuarentena por motivo y fecha | evidencia: E
SELECT fecha, motivo, count(*) AS filas FROM fuelwatch.ops.qr_precios_rechazados GROUP BY ALL ORDER BY fecha, motivo;

-- V08: schema drift detectado | evidencia: E
SELECT * FROM fuelwatch.gold.dim_producto WHERE NOT es_conocido;

-- V09: auditoria de ficheros (aceptados, rechazados y motivo) | evidencia: C, F
SELECT fecha, fichero, estado, motivo, bloqueante, n_estaciones FROM fuelwatch.ops.auditoria_ficheros ORDER BY ts DESC;

-- V10: correcciones aplicadas | evidencia: D
SELECT id_estacion, id_producto, fecha, precio, n_correcciones FROM fuelwatch.gold.fct_precio_diario WHERE n_correcciones > 0;

-- V11: efecto lunes, resumen nacional por producto | evidencia: negocio
SELECT id_producto, nombre_dia, round(avg(desviacion_media_pct), 3) AS desviacion_pct, sum(n_obs) AS n_obs
FROM fuelwatch.gold.mart_efecto_lunes WHERE id_producto IN ('gasoleo_a', 'gasolina_95_e5')
GROUP BY id_producto, dia_semana, nombre_dia ORDER BY id_producto, dia_semana;

-- V12: metricas de calidad de la ultima ejecucion | evidencia: E, F
SELECT * FROM fuelwatch.ops.dq_metricas WHERE run_id = (SELECT max_by(run_id, ts) FROM fuelwatch.ops.dq_metricas);
