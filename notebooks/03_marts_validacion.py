# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Marts, gobierno (tags y comentarios) y consultas de validacion V01–V11
# MAGIC - `mart_precio_diario_ccaa` (INSERT OVERWRITE), `mart_efecto_lunes` y `mart_ranking_rotulos` (CTAS).
# MAGIC - Post-chequeos criticos: unicidad de la fact y SCD2 (1 version vigente, sin solapes).
# MAGIC - Tags y `COMMENT` en todas las tablas (Bloque B).
# MAGIC - V01–V11 listas para capturar como evidencia.

# COMMAND ----------

dbutils.widgets.text("catalog", "fuelwatch")
dbutils.widgets.text("run_id", "manual")
dbutils.widgets.text("id_scd2", "4325")  # expected_carga2.json -> scd2.id_estacion
CAT = dbutils.widgets.get("catalog")
RUN_ID = dbutils.widgets.get("run_id")
ID_SCD2 = dbutils.widgets.get("id_scd2")
TAREA = "03_marts_validacion"

import datetime as dt

try:
    spark.sql("SET TIME ZONE 'UTC'")
except Exception as exc:  # noqa: BLE001
    print(f"AVISO zona horaria: {exc}")

METRICAS = []


def registrar(chequeo, valor, esperado, ok, critico=False):
    METRICAS.append((RUN_ID, TAREA, chequeo, float(valor), str(esperado), bool(ok), bool(critico),
                     dt.datetime.now(dt.UTC).replace(tzinfo=None)))


def volcar_metricas():
    if METRICAS:
        (spark.createDataFrame(METRICAS, "run_id STRING, tarea STRING, chequeo STRING, valor DOUBLE, esperado STRING, "
                                         "ok BOOLEAN, critico BOOLEAN, ts TIMESTAMP")
         .write.mode("append").saveAsTable(f"{CAT}.ops.dq_metricas"))
        METRICAS.clear()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Marts

# COMMAND ----------

spark.sql(f"""
INSERT OVERWRITE {CAT}.gold.mart_precio_diario_ccaa
SELECT f.fecha, f.id_ccaa, r.ccaa, f.id_producto,
       count(DISTINCT f.id_estacion) AS n_estaciones,
       CAST(avg(f.precio) AS DECIMAL(6,3)) AS precio_medio,
       CAST(percentile(CAST(f.precio AS DOUBLE), 0.5) AS DECIMAL(6,3)) AS precio_mediana,
       CAST(min(f.precio) AS DECIMAL(6,3)) AS precio_min,
       CAST(max(f.precio) AS DECIMAL(6,3)) AS precio_max
FROM {CAT}.gold.fct_precio_diario f
LEFT JOIN {CAT}.ops.ref_ccaa r ON r.id_ccaa = f.id_ccaa
GROUP BY f.fecha, f.id_ccaa, r.ccaa, f.id_producto
""")

# Efecto lunes (definicion del proyecto, no cambiar sin ADR): para cada (estacion, producto, semana ISO) con
# 7 observaciones, desviacion_pct = (precio - media_semana) / media_semana * 100; se promedia por dia de la
# semana. Rotulo en vigor ese dia (join point-in-time con dim_estacion). Solo rotulos con >= 50 estaciones.
spark.sql(f"""
CREATE OR REPLACE TABLE {CAT}.gold.mart_efecto_lunes
COMMENT 'Desviacion media (%) del precio de cada dia respecto a la media de su semana ISO completa (7 dias), por rotulo, CCAA y producto.'
AS
WITH base AS (
  SELECT f.id_estacion, f.id_producto, f.fecha, f.id_ccaa, CAST(f.precio AS DOUBLE) AS precio,
         d.dia_semana, d.nombre_dia, d.anio_iso, d.semana_iso
  FROM {CAT}.gold.fct_precio_diario f JOIN {CAT}.gold.dim_fecha d ON d.fecha = f.fecha
), semanas AS (
  SELECT *, count(*) OVER w AS n_dias, avg(precio) OVER w AS media_semana
  FROM base
  WINDOW w AS (PARTITION BY id_estacion, id_producto, anio_iso, semana_iso)
), completas AS (
  SELECT *, (precio - media_semana) / media_semana * 100 AS desviacion_pct FROM semanas WHERE n_dias = 7
), con_rotulo AS (
  SELECT c.*, e.rotulo
  FROM completas c
  JOIN {CAT}.gold.dim_estacion e
    ON e.id_estacion = c.id_estacion
   AND c.fecha BETWEEN e.valido_desde AND coalesce(e.valido_hasta, DATE'9999-12-31')
), rotulos AS (
  SELECT rotulo FROM con_rotulo GROUP BY rotulo HAVING count(DISTINCT id_estacion) >= 50
)
SELECT c.rotulo, c.id_ccaa, r.ccaa, c.id_producto, c.dia_semana, c.nombre_dia,
       count(*) AS n_obs, count(DISTINCT c.anio_iso, c.semana_iso) AS n_semanas,
       round(avg(c.desviacion_pct), 4) AS desviacion_media_pct
FROM con_rotulo c
JOIN rotulos USING (rotulo)
LEFT JOIN {CAT}.ops.ref_ccaa r ON r.id_ccaa = c.id_ccaa
GROUP BY c.rotulo, c.id_ccaa, r.ccaa, c.id_producto, c.dia_semana, c.nombre_dia
""")

# Ranking mensual de rotulos por precio medio (rotulo en vigor ese dia; solo rotulos con >= 50 estaciones
# en el mes y producto, mismo umbral que el efecto lunes). ranking 1 = el mas barato.
spark.sql(f"""
CREATE OR REPLACE TABLE {CAT}.gold.mart_ranking_rotulos
COMMENT 'Ranking mensual de rotulos por precio medio y producto (1 = mas barato; rotulos con >= 50 estaciones).'
AS
WITH b AS (
  SELECT year(f.fecha) AS anio, month(f.fecha) AS mes, f.id_producto, e.rotulo, f.id_estacion, f.precio
  FROM {CAT}.gold.fct_precio_diario f
  JOIN {CAT}.gold.dim_estacion e
    ON e.id_estacion = f.id_estacion
   AND f.fecha BETWEEN e.valido_desde AND coalesce(e.valido_hasta, DATE'9999-12-31')
), agg AS (
  SELECT anio, mes, id_producto, rotulo, count(DISTINCT id_estacion) AS n_estaciones,
         CAST(avg(precio) AS DECIMAL(6,3)) AS precio_medio
  FROM b GROUP BY anio, mes, id_producto, rotulo
  HAVING count(DISTINCT id_estacion) >= 50
)
SELECT *, dense_rank() OVER (PARTITION BY anio, mes, id_producto ORDER BY precio_medio) AS ranking FROM agg
""")
for t in ("mart_precio_diario_ccaa", "mart_efecto_lunes", "mart_ranking_rotulos"):
    print(t, spark.table(f"{CAT}.gold.{t}").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Post-chequeos criticos (T5)

# COMMAND ----------

dup = spark.sql(f"""SELECT count(*) - count(DISTINCT id_estacion, id_producto, fecha) AS d
                   FROM {CAT}.gold.fct_precio_diario""").first().d
registrar("fct_unicidad_clave", dup, "0", dup == 0, critico=True)
sin_vigente = spark.sql(f"""SELECT count(*) AS n FROM (SELECT id_estacion FROM {CAT}.gold.dim_estacion
    GROUP BY id_estacion HAVING sum(CASE WHEN es_actual THEN 1 ELSE 0 END) <> 1)""").first().n
registrar("scd2_una_version_vigente", sin_vigente, "0", sin_vigente == 0, critico=True)
solapes = spark.sql(f"""SELECT count(*) AS n FROM {CAT}.gold.dim_estacion a JOIN {CAT}.gold.dim_estacion b
    ON a.id_estacion = b.id_estacion AND a.sk_estacion < b.sk_estacion
   AND a.valido_desde <= coalesce(b.valido_hasta, DATE'9999-12-31')
   AND b.valido_desde <= coalesce(a.valido_hasta, DATE'9999-12-31')""").first().n
registrar("scd2_sin_solapes", solapes, "0", solapes == 0, critico=True)
huerfanas = spark.sql(f"""SELECT count(*) AS n FROM {CAT}.gold.fct_precio_diario f
    LEFT ANTI JOIN {CAT}.gold.dim_producto p ON p.id_producto = f.id_producto""").first().n
registrar("fct_productos_sin_dimension", huerfanas, "0", huerfanas == 0, critico=True)
criticos_ko = [x[2] for x in METRICAS if x[6] and not x[5]]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gobierno: tags y comentarios (Bloque B)

# COMMAND ----------

TAGS_BASE = "'dominio'='energia', 'fuente'='MITECO', 'licencia'='datos_abiertos'"
TABLAS = {
    "bronze": ["brz_precios_raw"],
    "silver": ["slv_precios", "slv_estaciones", "slv_precios_candidatos"],
    "gold": ["dim_estacion", "dim_producto", "dim_geografia", "dim_fecha", "fct_precio_diario",
             "mart_precio_diario_ccaa", "mart_efecto_lunes", "mart_ranking_rotulos"],
    "ops": ["auditoria_ficheros", "control_cargas", "dq_metricas", "qr_precios_rechazados", "acl_ccaa", "ref_ccaa"],
}
COMENTARIOS_GOLD = {
    "fct_precio_diario": {
        "id_estacion": "IDEESS del MITECO (texto, conserva ceros a la izquierda)",
        "id_producto": "Producto normalizado (p. ej. gasoleo_a). Clave de dim_producto",
        "fecha": "Fecha de negocio del snapshot (de la ruta fecha=AAAA-MM-DD)",
        "id_ccaa": "Codigo IDCCAA del MITECO (desnormalizado para el row filter)",
        "precio": "Precio de venta al publico. Unidad en dim_producto.unidad",
        "n_correcciones": "Veces que el precio se ha corregido tras la primera carga",
        "primera_carga_ts": "Momento de la primera insercion",
        "actualizado_ts": "Momento de la ultima modificacion",
        "fichero_origen": "Fichero de landing del que procede el valor vigente",
    },
    "dim_estacion": {
        "sk_estacion": "Clave subrogada (identity)", "id_estacion": "IDEESS del MITECO",
        "rotulo": "Marca comercial en mayusculas (SCD2)", "direccion": "Direccion (SCD2)", "cp": "Codigo postal (SCD1)",
        "localidad": "Localidad", "municipio": "Municipio", "provincia": "Provincia",
        "id_municipio": "Codigo de municipio del MITECO", "id_provincia": "Codigo de provincia",
        "id_ccaa": "Codigo IDCCAA del MITECO", "latitud": "Latitud WGS84 (SCD1)", "longitud": "Longitud WGS84 (SCD1)",
        "margen": "Margen de la via (SCD2)", "horario": "Horario (SCD2)", "tipo_venta": "Tipo de venta (SCD2)",
        "remision": "Remision (SCD2)", "attr_hash": "sha2 de los atributos SCD2",
        "valido_desde": "Inicio de vigencia de la version", "valido_hasta": "Fin de vigencia (NULL = vigente)",
        "es_actual": "true en la version vigente", "actualizado_ts": "Ultima modificacion",
    },
    "dim_producto": {
        "id_producto": "Producto normalizado", "nombre": "Nombre legible", "unidad": "EUR/l o EUR/kg",
        "precio_min": "Limite inferior de la regla precio_valido", "precio_max": "Limite superior de la regla",
        "es_conocido": "false = producto nuevo detectado en la API (schema drift)",
        "primera_fecha": "Primera fecha con precio valido", "alta_ts": "Alta en la dimension",
    },
    "dim_geografia": {
        "id_municipio": "Codigo de municipio", "municipio": "Municipio", "id_provincia": "Codigo de provincia",
        "provincia": "Provincia", "id_ccaa": "Codigo IDCCAA del MITECO", "ccaa": "Comunidad autonoma",
    },
    "dim_fecha": {
        "fecha": "Fecha", "anio": "Año", "mes": "Mes", "dia": "Dia del mes", "dia_semana": "Dia ISO (1 = lunes)",
        "nombre_dia": "Nombre del dia", "semana_iso": "Semana ISO", "anio_iso": "Año ISO de la semana",
        "es_fin_de_semana": "Sabado o domingo",
    },
    "mart_precio_diario_ccaa": {
        "fecha": "Fecha", "id_ccaa": "Codigo IDCCAA", "ccaa": "Comunidad autonoma", "id_producto": "Producto",
        "n_estaciones": "Estaciones con precio", "precio_medio": "Media", "precio_mediana": "Mediana",
        "precio_min": "Minimo", "precio_max": "Maximo",
    },
    "mart_efecto_lunes": {
        "rotulo": "Rotulo en vigor ese dia", "id_ccaa": "Codigo IDCCAA", "ccaa": "Comunidad autonoma",
        "id_producto": "Producto", "dia_semana": "Dia ISO (1 = lunes)", "nombre_dia": "Nombre del dia",
        "n_obs": "Observaciones", "n_semanas": "Semanas ISO completas",
        "desviacion_media_pct": "Desviacion media (%) frente a la media de la semana",
    },
    "mart_ranking_rotulos": {
        "anio": "Año", "mes": "Mes", "id_producto": "Producto", "rotulo": "Rotulo",
        "n_estaciones": "Estaciones del rotulo", "precio_medio": "Precio medio del mes",
        "ranking": "Posicion (1 = mas barato)",
    },
}
fallos_gobierno = []
for esquema, tablas in TABLAS.items():
    for t in tablas:
        try:
            spark.sql(f"ALTER TABLE {CAT}.{esquema}.{t} SET TAGS ('capa'='{esquema}', {TAGS_BASE})")
        except Exception as exc:  # noqa: BLE001
            fallos_gobierno.append((f"{esquema}.{t}", "tags", str(exc)[:200]))
for t, cols in COMENTARIOS_GOLD.items():
    for c, txt in cols.items():
        try:
            spark.sql(f"ALTER TABLE {CAT}.gold.{t} ALTER COLUMN {c} COMMENT '{txt}'")
        except Exception as exc:  # noqa: BLE001
            fallos_gobierno.append((f"gold.{t}.{c}", "comment", str(exc)[:200]))
spark.sql(f"COMMENT ON TABLE {CAT}.gold.fct_precio_diario IS "
          "'Precio diario por estacion y producto (EUR/l o EUR/kg segun dim_producto). Grano: estacion x producto x dia.'")
registrar("gobierno_fallos_tags_comentarios", len(fallos_gobierno), "0", not fallos_gobierno)
for f in fallos_gobierno:
    print("AVISO", f)
display(spark.sql(f"DESCRIBE TABLE EXTENDED {CAT}.gold.fct_precio_diario"))
display(spark.sql(f"SELECT * FROM {CAT}.information_schema.table_tags WHERE schema_name IN ('gold','silver','bronze','ops')"))

# COMMAND ----------

volcar_metricas()
if criticos_ko:
    raise Exception(f"T5: post-chequeos criticos KO: {criticos_ko}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Consultas de validacion (las mismas que `sql/02_consultas_validacion.sql`)

# COMMAND ----------

# MAGIC %md
# MAGIC **V01** · Reconciliacion por fecha landing → bronze → silver/cuarentena → gold | C, E

# COMMAND ----------

display(spark.sql(f"""
SELECT b.fecha, b.filas_bronze, c.candidatos, s.validos, q.rechazados, f.filas_fact,
       c.candidatos = coalesce(s.validos, 0) + coalesce(q.rechazados, 0) AS cuadra_silver,
       coalesce(s.validos, 0) = coalesce(f.filas_fact, 0) AS cuadra_gold
FROM (SELECT fecha, count(*) filas_bronze FROM {CAT}.bronze.brz_precios_raw GROUP BY fecha) b
LEFT JOIN (SELECT fecha, count(*) candidatos FROM {CAT}.silver.slv_precios_candidatos GROUP BY fecha) c USING (fecha)
LEFT JOIN (SELECT fecha, count(*) validos FROM {CAT}.silver.slv_precios GROUP BY fecha) s USING (fecha)
LEFT JOIN (SELECT fecha, count(*) rechazados FROM {CAT}.ops.qr_precios_rechazados GROUP BY fecha) q USING (fecha)
LEFT JOIN (SELECT fecha, count(*) filas_fact FROM {CAT}.gold.fct_precio_diario GROUP BY fecha) f USING (fecha)
ORDER BY b.fecha"""))

# COMMAND ----------

# MAGIC %md **V02** · Unicidad de la clave de negocio | D

# COMMAND ----------

display(spark.sql(f"""SELECT count(*) AS filas, count(DISTINCT id_estacion, id_producto, fecha) AS claves
                     FROM {CAT}.gold.fct_precio_diario"""))

# COMMAND ----------

# MAGIC %md **V03** · Metricas de cada MERGE (Carga 1 vs Carga 2) | D

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {CAT}.gold.fct_precio_diario")
        .selectExpr("version", "timestamp", "operation",
                    "operationMetrics['numTargetRowsInserted'] AS insertadas",
                    "operationMetrics['numTargetRowsUpdated'] AS actualizadas",
                    "operationMetrics['numSourceRows'] AS filas_origen"))

# COMMAND ----------

# MAGIC %md **V04** · Time travel: filas por fecha en la version de la Carga 1 (primer MERGE) vs ahora | D

# COMMAND ----------

v_carga1 = spark.sql(f"DESCRIBE HISTORY {CAT}.gold.fct_precio_diario") \
    .filter("operation = 'MERGE'").agg({"version": "min"}).first()[0]
print("version Carga 1 =", v_carga1)
if v_carga1 is not None:
    display(spark.sql(f"""
    SELECT 'carga1' AS foto, fecha, count(*) AS filas, sum(n_correcciones) AS correcciones
    FROM {CAT}.gold.fct_precio_diario VERSION AS OF {v_carga1} GROUP BY fecha
    UNION ALL
    SELECT 'actual', fecha, count(*), sum(n_correcciones) FROM {CAT}.gold.fct_precio_diario GROUP BY fecha
    ORDER BY fecha, foto"""))

# COMMAND ----------

# MAGIC %md **V05** · SCD2 de la estacion inyectada (`expected_carga2.json` → `scd2.id_estacion`) | D

# COMMAND ----------

display(spark.sql(f"""SELECT sk_estacion, id_estacion, rotulo, valido_desde, valido_hasta, es_actual
                     FROM {CAT}.gold.dim_estacion WHERE id_estacion = '{ID_SCD2}' ORDER BY valido_desde"""))

# COMMAND ----------

# MAGIC %md **V06** · Integridad SCD2: estaciones sin exactamente 1 version vigente y solapes (ambas deben salir vacias) | D

# COMMAND ----------

display(spark.sql(f"""SELECT id_estacion FROM {CAT}.gold.dim_estacion GROUP BY id_estacion
                     HAVING sum(CASE WHEN es_actual THEN 1 ELSE 0 END) <> 1"""))
display(spark.sql(f"""SELECT a.id_estacion FROM {CAT}.gold.dim_estacion a JOIN {CAT}.gold.dim_estacion b
  ON a.id_estacion = b.id_estacion AND a.sk_estacion < b.sk_estacion
 AND a.valido_desde <= coalesce(b.valido_hasta, DATE'9999-12-31')
 AND b.valido_desde <= coalesce(a.valido_hasta, DATE'9999-12-31')"""))
display(spark.sql(f"""SELECT count(*) AS versiones, count(DISTINCT id_estacion) AS estaciones,
                            count_if(NOT es_actual) AS versiones_cerradas FROM {CAT}.gold.dim_estacion"""))

# COMMAND ----------

# MAGIC %md **V07** · Cuarentena por motivo y fecha | E

# COMMAND ----------

display(spark.sql(f"""SELECT fecha, motivo, id_producto, count(*) AS filas FROM {CAT}.ops.qr_precios_rechazados
                     GROUP BY ALL ORDER BY fecha, motivo, id_producto"""))

# COMMAND ----------

# MAGIC %md **V08** · Schema drift detectado | E

# COMMAND ----------

display(spark.sql(f"""SELECT p.*, (SELECT count(*) FROM {CAT}.gold.fct_precio_diario f
                                    WHERE f.id_producto = p.id_producto) AS filas_fact
                     FROM {CAT}.gold.dim_producto p WHERE NOT es_conocido"""))

# COMMAND ----------

# MAGIC %md **V09** · Auditoria de ficheros (aceptados, rechazados y motivo) | C, F

# COMMAND ----------

display(spark.sql(f"""SELECT fecha, fichero, tipo_fichero, estado, motivo, bloqueante, n_estaciones, run_id, ts
                     FROM {CAT}.ops.auditoria_ficheros ORDER BY ts DESC, fichero"""))

# COMMAND ----------

# MAGIC %md **V10** · Correcciones aplicadas | D

# COMMAND ----------

display(spark.sql(f"""SELECT id_estacion, id_producto, fecha, precio, n_correcciones, fichero_origen
                     FROM {CAT}.gold.fct_precio_diario WHERE n_correcciones > 0"""))

# COMMAND ----------

# MAGIC %md **V11** · Efecto lunes: resumen nacional por producto | negocio

# COMMAND ----------

display(spark.sql(f"""
SELECT id_producto, dia_semana, nombre_dia, round(sum(desviacion_media_pct * n_obs) / sum(n_obs), 4) AS desviacion_pct,
       sum(n_obs) AS n_obs, max(n_semanas) AS n_semanas
FROM {CAT}.gold.mart_efecto_lunes WHERE id_producto IN ('gasoleo_a', 'gasolina_95_e5')
GROUP BY id_producto, dia_semana, nombre_dia ORDER BY id_producto, dia_semana"""))
