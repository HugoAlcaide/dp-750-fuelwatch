# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Gold: MERGE idempotentes
# MAGIC Orden: `dim_producto` (schema drift) → `dim_geografia` (SCD1) → `dim_estacion` (SCD2 + SCD1, una MERGE por
# MAGIC fecha en orden ascendente) → `fct_precio_diario` (upsert con marca de agua por `ingest_ts`) → `control_cargas`.
# MAGIC Relanzarlo sin datos nuevos produce 0 inserciones y 0 actualizaciones. Las metricas de cada MERGE
# MAGIC (`operationMetrics` de `DESCRIBE HISTORY`) se guardan en `ops.dq_metricas`.

# COMMAND ----------

dbutils.widgets.text("catalog", "fuelwatch")
dbutils.widgets.text("run_id", "manual")
CAT = dbutils.widgets.get("catalog")
RUN_ID = dbutils.widgets.get("run_id")
TAREA = "02_gold_merge"

import datetime as dt

try:
    spark.sql("SET TIME ZONE 'UTC'")
except Exception as exc:  # noqa: BLE001
    print(f"AVISO zona horaria: {exc}")

# Copia de src/fuelwatch/quality.PRODUCTOS: (nombre, unidad, precio_min, precio_max)
PRODUCTOS = {
    "adblue": ("AdBlue", "EUR/l", 0.30, 3.00),
    "amoniaco": ("Amoniaco", "EUR/kg", 0.20, 6.00),
    "biodiesel": ("Biodiesel", "EUR/l", 0.80, 3.00),
    "bioetanol": ("Bioetanol", "EUR/l", 0.80, 3.00),
    "biogas_natural_comprimido": ("Biogas natural comprimido", "EUR/kg", 0.50, 4.00),
    "biogas_natural_licuado": ("Biogas natural licuado", "EUR/kg", 0.50, 4.00),
    "diesel_renovable": ("Diesel renovable", "EUR/l", 0.80, 3.50),
    "gas_natural_comprimido": ("Gas natural comprimido", "EUR/kg", 0.50, 4.00),
    "gas_natural_licuado": ("Gas natural licuado", "EUR/kg", 0.50, 4.00),
    "gases_licuados_del_petroleo": ("GLP", "EUR/l", 0.40, 2.50),
    "gasoleo_a": ("Gasoleo A", "EUR/l", 0.80, 3.00),
    "gasoleo_b": ("Gasoleo B", "EUR/l", 0.60, 3.00),
    "gasoleo_premium": ("Gasoleo Premium", "EUR/l", 0.80, 3.20),
    "gasolina_95_e10": ("Gasolina 95 E10", "EUR/l", 0.80, 3.50),
    "gasolina_95_e25": ("Gasolina 95 E25", "EUR/l", 0.80, 3.50),
    "gasolina_95_e5": ("Gasolina 95 E5", "EUR/l", 0.80, 3.50),
    "gasolina_95_e5_premium": ("Gasolina 95 E5 Premium", "EUR/l", 0.80, 3.50),
    "gasolina_95_e85": ("Gasolina 95 E85", "EUR/l", 0.60, 3.50),
    "gasolina_98_e10": ("Gasolina 98 E10", "EUR/l", 0.80, 3.50),
    "gasolina_98_e5": ("Gasolina 98 E5", "EUR/l", 0.80, 3.50),
    "gasolina_renovable": ("Gasolina renovable", "EUR/l", 0.80, 3.50),
    "hidrogeno": ("Hidrogeno", "EUR/kg", 5.00, 30.00),
    "metanol": ("Metanol", "EUR/l", 0.20, 6.00),
}
RANGO_DESCONOCIDO = (0.30, 5.00)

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


def metricas_ultimo_merge(tabla, etiqueta):
    """Lee operationMetrics de la ultima version de la tabla y las registra."""
    h = spark.sql(f"DESCRIBE HISTORY {tabla} LIMIT 1").first()
    om = h.operationMetrics or {}
    ins = int(om.get("numTargetRowsInserted", 0))
    upd = int(om.get("numTargetRowsUpdated", 0))
    registrar(f"{etiqueta}_insertadas", ins, f"version {h.version} {h.operation}", True)
    registrar(f"{etiqueta}_actualizadas", upd, f"version {h.version} {h.operation}", True)
    print(f"{etiqueta}: version={h.version} op={h.operation} insertadas={ins} actualizadas={upd}")
    return ins, upd


def control_fecha(proceso):
    r = spark.sql(f"SELECT ultima_fecha FROM {CAT}.ops.control_cargas WHERE proceso = '{proceso}'").first()
    return r.ultima_fecha if r else None


def sql_marca(proceso):
    """Subconsulta SQL con la marca de agua de ingest_ts (1900-01-01 si aun no hay)."""
    return (f"(SELECT coalesce(max(ultimo_ingest_ts), TIMESTAMP'1900-01-01') FROM {CAT}.ops.control_cargas "
            f"WHERE proceso = '{proceso}')")


def guardar_control(proceso, sql_ultimo_ingest_ts="CAST(NULL AS TIMESTAMP)", sql_ultima_fecha="CAST(NULL AS DATE)"):
    """Las marcas se pasan como expresiones SQL: los timestamps no hacen ida y vuelta por Python (zona horaria)."""
    spark.sql(f"""
    MERGE INTO {CAT}.ops.control_cargas t
    USING (SELECT '{proceso}' AS proceso, ({sql_ultimo_ingest_ts}) AS ultimo_ingest_ts,
                  ({sql_ultima_fecha}) AS ultima_fecha, '{RUN_ID}' AS run_id) s
    ON t.proceso = s.proceso
    WHEN MATCHED THEN UPDATE SET t.ultimo_ingest_ts = s.ultimo_ingest_ts, t.ultima_fecha = s.ultima_fecha,
                                 t.run_id = s.run_id, t.actualizado_ts = current_timestamp()
    WHEN NOT MATCHED THEN INSERT (proceso, ultimo_ingest_ts, ultima_fecha, run_id, actualizado_ts)
      VALUES (s.proceso, s.ultimo_ingest_ts, s.ultima_fecha, s.run_id, current_timestamp())""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_producto (catalogo conocido + productos nuevos detectados = schema drift)

# COMMAND ----------

lo_d, hi_d = RANGO_DESCONOCIDO
spark.createDataFrame(
    [(k, n, u, lo, hi) for k, (n, u, lo, hi) in PRODUCTOS.items()],
    "id_producto STRING, nombre STRING, unidad STRING, precio_min DOUBLE, precio_max DOUBLE",
).createOrReplaceTempView("productos_conocidos")
spark.sql(f"""
MERGE INTO {CAT}.gold.dim_producto t
USING (
  SELECT c.id_producto, c.nombre, c.unidad, CAST(c.precio_min AS DECIMAL(6,3)) AS precio_min,
         CAST(c.precio_max AS DECIMAL(6,3)) AS precio_max, true AS es_conocido, p.primera_fecha
  FROM productos_conocidos c
  LEFT JOIN (SELECT id_producto, min(fecha) AS primera_fecha FROM {CAT}.silver.slv_precios GROUP BY id_producto) p
    USING (id_producto)
  UNION ALL
  SELECT id_producto, id_producto AS nombre, CAST(NULL AS STRING) AS unidad,
         CAST({lo_d} AS DECIMAL(6,3)), CAST({hi_d} AS DECIMAL(6,3)), false, min(fecha)
  FROM {CAT}.silver.slv_precios
  WHERE id_producto NOT IN (SELECT id_producto FROM productos_conocidos)
  GROUP BY id_producto
) s ON t.id_producto = s.id_producto
WHEN MATCHED AND (NOT (t.precio_min <=> s.precio_min) OR NOT (t.precio_max <=> s.precio_max)
                  OR NOT (t.es_conocido <=> s.es_conocido) OR NOT (t.primera_fecha <=> s.primera_fecha)) THEN UPDATE SET
  t.nombre = s.nombre, t.unidad = s.unidad, t.precio_min = s.precio_min, t.precio_max = s.precio_max,
  t.es_conocido = s.es_conocido, t.primera_fecha = s.primera_fecha
WHEN NOT MATCHED THEN INSERT (id_producto, nombre, unidad, precio_min, precio_max, es_conocido, primera_fecha, alta_ts)
  VALUES (s.id_producto, s.nombre, s.unidad, s.precio_min, s.precio_max, s.es_conocido, s.primera_fecha,
          current_timestamp())
""")
metricas_ultimo_merge(f"{CAT}.gold.dim_producto", "dim_producto")
display(spark.sql(f"SELECT * FROM {CAT}.gold.dim_producto WHERE NOT es_conocido"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_geografia (SCD1 por municipio, ultimo dia disponible)

# COMMAND ----------

spark.sql(f"""
MERGE INTO {CAT}.gold.dim_geografia t
USING (
  SELECT e.id_municipio, max(e.municipio) AS municipio, max(e.id_provincia) AS id_provincia,
         max(e.provincia) AS provincia, max(e.id_ccaa) AS id_ccaa, max(r.ccaa) AS ccaa
  FROM {CAT}.silver.slv_estaciones e
  LEFT JOIN {CAT}.ops.ref_ccaa r ON r.id_ccaa = e.id_ccaa
  WHERE e.fecha = (SELECT max(fecha) FROM {CAT}.silver.slv_estaciones) AND e.id_municipio IS NOT NULL
  GROUP BY e.id_municipio
) s ON t.id_municipio = s.id_municipio
WHEN MATCHED AND (NOT (t.municipio <=> s.municipio) OR NOT (t.id_provincia <=> s.id_provincia)
                  OR NOT (t.provincia <=> s.provincia) OR NOT (t.id_ccaa <=> s.id_ccaa) OR NOT (t.ccaa <=> s.ccaa))
  THEN UPDATE SET t.municipio = s.municipio, t.id_provincia = s.id_provincia, t.provincia = s.provincia,
                  t.id_ccaa = s.id_ccaa, t.ccaa = s.ccaa
WHEN NOT MATCHED THEN INSERT *
""")
metricas_ultimo_merge(f"{CAT}.gold.dim_geografia", "dim_geografia")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_estacion (SCD2 sobre rotulo, direccion, horario, margen, tipo_venta, remision; SCD1 sobre coordenadas y CP)
# MAGIC Una MERGE por fecha nueva, en orden ascendente. Los cambios de fechas ya procesadas (reenvios) se ignoran
# MAGIC y se registran en `dq_metricas` (limitacion documentada).

# COMMAND ----------

ultima_fecha = control_fecha("dim_estacion")
fechas = [r.fecha for r in spark.sql(
    f"SELECT DISTINCT fecha FROM {CAT}.silver.slv_estaciones "
    + (f"WHERE fecha > DATE'{ultima_fecha}' " if ultima_fecha else "") + "ORDER BY fecha").collect()]
ignoradas = 0
if ultima_fecha:
    ignoradas = spark.sql(f"""SELECT count(DISTINCT fecha) AS n FROM {CAT}.silver.slv_estaciones
        WHERE fecha <= DATE'{ultima_fecha}' AND ingest_ts > {sql_marca('dim_estacion_ingest')}""").first().n
registrar("dim_estacion_fechas_tardias_ignoradas", ignoradas, "0 (limitacion SCD2 documentada)", True)
print(f"Fechas a procesar: {fechas}; fechas tardias ignoradas: {ignoradas}")

MERGE_SCD2 = f"""
MERGE INTO {CAT}.gold.dim_estacion AS t
USING (
  SELECT u.id_estacion AS merge_key, u.* FROM upd_estaciones u
  UNION ALL
  SELECT NULL AS merge_key, u.*
  FROM upd_estaciones u
  JOIN {CAT}.gold.dim_estacion d ON d.id_estacion = u.id_estacion AND d.es_actual
  WHERE d.attr_hash <> u.attr_hash
) AS s
ON t.id_estacion = s.merge_key AND t.es_actual
WHEN MATCHED AND t.attr_hash <> s.attr_hash THEN UPDATE SET
  t.es_actual = false, t.valido_hasta = date_sub(s.fecha, 1), t.actualizado_ts = current_timestamp()
WHEN MATCHED AND (NOT (t.latitud <=> s.latitud) OR NOT (t.longitud <=> s.longitud) OR NOT (t.cp <=> s.cp)) THEN UPDATE SET
  t.latitud = s.latitud, t.longitud = s.longitud, t.cp = s.cp, t.actualizado_ts = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  id_estacion, rotulo, direccion, cp, localidad, municipio, provincia, id_municipio, id_provincia, id_ccaa,
  latitud, longitud, margen, horario, tipo_venta, remision, attr_hash, valido_desde, valido_hasta, es_actual, actualizado_ts)
VALUES (
  s.id_estacion, s.rotulo, s.direccion, s.cp, s.localidad, s.municipio, s.provincia, s.id_municipio, s.id_provincia,
  s.id_ccaa, s.latitud, s.longitud, s.margen, s.horario, s.tipo_venta, s.remision, s.attr_hash, s.fecha, NULL, true,
  current_timestamp())
"""
tot_ins = tot_upd = 0
for f in fechas:
    spark.sql(f"""SELECT id_estacion, fecha, rotulo, direccion, cp, localidad, municipio, provincia, id_municipio,
                         id_provincia, id_ccaa, latitud, longitud, margen, horario, tipo_venta, remision, attr_hash
                  FROM {CAT}.silver.slv_estaciones
                  WHERE fecha = DATE'{f}' AND id_estacion IS NOT NULL""").createOrReplaceTempView("upd_estaciones")
    spark.sql(MERGE_SCD2)
    ins, upd = metricas_ultimo_merge(f"{CAT}.gold.dim_estacion", f"dim_estacion_{f}")
    tot_ins, tot_upd = tot_ins + ins, tot_upd + upd
    guardar_control("dim_estacion", sql_ultima_fecha=f"DATE'{f}'")
guardar_control("dim_estacion_ingest", sql_ultimo_ingest_ts=f"SELECT max(ingest_ts) FROM {CAT}.silver.slv_estaciones")
print(f"dim_estacion total: insertadas={tot_ins} actualizadas={tot_upd}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fct_precio_diario (upsert; marca de agua por `ingest_ts`, asi entran las correcciones de dias ya cargados)

# COMMAND ----------

spark.sql(f"SELECT * FROM {CAT}.silver.slv_precios WHERE ingest_ts > {sql_marca('fct_precio_diario')}") \
    .createOrReplaceTempView("upd_precios")
n_upd_precios = spark.sql("SELECT count(*) AS n FROM upd_precios").first().n
print(f"filas de silver por encima de la marca de agua: {n_upd_precios}")
spark.sql(f"""
MERGE INTO {CAT}.gold.fct_precio_diario AS t
USING upd_precios AS s
ON t.id_estacion = s.id_estacion AND t.id_producto = s.id_producto AND t.fecha = s.fecha
WHEN MATCHED AND t.precio <> s.precio THEN UPDATE SET
  t.precio = s.precio, t.n_correcciones = t.n_correcciones + 1,
  t.actualizado_ts = current_timestamp(), t.fichero_origen = s.fichero
WHEN NOT MATCHED THEN INSERT
  (id_estacion, id_producto, fecha, id_ccaa, precio, n_correcciones, primera_carga_ts, actualizado_ts, fichero_origen)
VALUES (s.id_estacion, s.id_producto, s.fecha, s.id_ccaa, s.precio, 0, current_timestamp(), current_timestamp(), s.fichero)
""")
ins, upd = metricas_ultimo_merge(f"{CAT}.gold.fct_precio_diario", "fct_precio_diario")
registrar("fct_filas_upd_precios", n_upd_precios, "insertadas + actualizadas + sin cambios", ins + upd <= n_upd_precios,
          critico=True)
if n_upd_precios:
    guardar_control("fct_precio_diario", sql_ultimo_ingest_ts=f"SELECT max(ingest_ts) FROM {CAT}.silver.slv_precios")

# COMMAND ----------

volcar_metricas()
display(spark.sql(f"SELECT * FROM {CAT}.ops.control_cargas ORDER BY proceso"))
display(spark.sql(f"SELECT chequeo, valor, esperado, ok FROM {CAT}.ops.dq_metricas "
                  f"WHERE run_id = '{RUN_ID}' AND tarea = '{TAREA}' ORDER BY ts"))
