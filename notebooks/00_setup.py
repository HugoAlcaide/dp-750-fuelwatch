# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup de FuelWatch ES (idempotente)
# MAGIC Crea esquemas, Volume de landing, tablas Delta de bronze/gold/ops, `dim_fecha` y la referencia de CCAA.
# MAGIC Se puede ejecutar las veces que haga falta: todo es `IF NOT EXISTS` o `MERGE`. No borra nada.

# COMMAND ----------

dbutils.widgets.text("catalog", "fuelwatch")
CAT = dbutils.widgets.get("catalog")
VOL = f"/Volumes/{CAT}/landing/ficheros"
print(CAT, VOL)

# COMMAND ----------

# El catalogo ya existe en el workspace; si no, se intenta crear (en Free Edition puede requerir la UI).
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CAT}")
except Exception as exc:  # noqa: BLE001
    print(f"AVISO: no se pudo crear el catalogo (si ya existe, ignorar): {exc}")
spark.sql(f"USE CATALOG {CAT}")
for esquema, comentario in [
    ("landing", "Ficheros crudos del MITECO (Volume)"),
    ("bronze", "Copia fiel del origen: una fila por estacion y fichero"),
    ("silver", "Datos limpios, tipados y deduplicados"),
    ("gold", "Modelo dimensional y marts de negocio"),
    ("ops", "Auditoria, control de cargas, metricas de calidad y cuarentena"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{esquema} COMMENT '{comentario}'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.landing.ficheros COMMENT 'Landing de snapshots JSON del MITECO'")
for carpeta in ("inbox", "aceptados", "rechazados", "ref"):
    dbutils.fs.mkdirs(f"{VOL}/{carpeta}")
display(dbutils.fs.ls(VOL))

# COMMAND ----------

DDL = [
    # ---------- bronze ----------
    f"""CREATE TABLE IF NOT EXISTS {CAT}.bronze.brz_precios_raw (
      fecha DATE, fecha_api STRING, estacion MAP<STRING, STRING>, fichero STRING,
      fichero_mod_ts TIMESTAMP, tipo_fichero STRING, ingest_ts TIMESTAMP
    ) COMMENT 'Snapshots del MITECO, una fila por estacion y fichero. Claves originales en un mapa.'""",
    # ---------- gold ----------
    f"""CREATE TABLE IF NOT EXISTS {CAT}.gold.dim_estacion (
      sk_estacion BIGINT GENERATED ALWAYS AS IDENTITY,
      id_estacion STRING NOT NULL, rotulo STRING, direccion STRING, cp STRING, localidad STRING,
      municipio STRING, provincia STRING, id_municipio STRING, id_provincia STRING, id_ccaa STRING,
      latitud DOUBLE, longitud DOUBLE, margen STRING, horario STRING, tipo_venta STRING, remision STRING,
      attr_hash STRING NOT NULL,
      valido_desde DATE NOT NULL, valido_hasta DATE, es_actual BOOLEAN NOT NULL,
      actualizado_ts TIMESTAMP
    ) COMMENT 'Estaciones de servicio. SCD2 sobre rotulo, direccion, horario, margen, tipo_venta y remision; SCD1 sobre coordenadas y CP.'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.gold.dim_producto (
      id_producto STRING NOT NULL, nombre STRING, unidad STRING,
      precio_min DECIMAL(6,3), precio_max DECIMAL(6,3), es_conocido BOOLEAN,
      primera_fecha DATE, alta_ts TIMESTAMP
    ) COMMENT 'Catalogo de productos. es_conocido = false detecta schema drift (producto nuevo en la API).'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.gold.dim_geografia (
      id_municipio STRING NOT NULL, municipio STRING, id_provincia STRING, provincia STRING,
      id_ccaa STRING, ccaa STRING
    ) COMMENT 'Municipio, provincia y comunidad autonoma (SCD1).'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.gold.dim_fecha (
      fecha DATE NOT NULL, anio INT, mes INT, dia INT, dia_semana INT, nombre_dia STRING,
      semana_iso INT, anio_iso INT, es_fin_de_semana BOOLEAN
    ) COMMENT 'Calendario 2026. dia_semana ISO: 1 = lunes.'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.gold.fct_precio_diario (
      id_estacion STRING NOT NULL, id_producto STRING NOT NULL, fecha DATE NOT NULL, id_ccaa STRING,
      precio DECIMAL(6,3) NOT NULL, n_correcciones INT NOT NULL,
      primera_carga_ts TIMESTAMP, actualizado_ts TIMESTAMP, fichero_origen STRING
    ) CLUSTER BY (fecha, id_producto)
      COMMENT 'Precio diario por estacion y producto. Grano: estacion x producto x dia. Upsert idempotente.'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.gold.mart_precio_diario_ccaa (
      fecha DATE, id_ccaa STRING, ccaa STRING, id_producto STRING, n_estaciones BIGINT,
      precio_medio DECIMAL(6,3), precio_mediana DECIMAL(6,3), precio_min DECIMAL(6,3), precio_max DECIMAL(6,3)
    ) COMMENT 'Precio diario por comunidad autonoma y producto. Se reescribe con INSERT OVERWRITE.'""",
    # ---------- ops ----------
    f"""CREATE TABLE IF NOT EXISTS {CAT}.ops.auditoria_ficheros (
      fichero STRING, fecha DATE, tipo_fichero STRING, sha256 STRING, n_estaciones INT,
      estado STRING, motivo STRING, bloqueante BOOLEAN, run_id STRING, ts TIMESTAMP
    ) COMMENT 'Un registro por fichero validado en landing: ACEPTADO o RECHAZADO con motivo.'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.ops.control_cargas (
      proceso STRING, ultimo_ingest_ts TIMESTAMP, ultima_fecha DATE, run_id STRING, actualizado_ts TIMESTAMP
    ) COMMENT 'Marcas de agua de los procesos incrementales de gold.'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.ops.dq_metricas (
      run_id STRING, tarea STRING, chequeo STRING, valor DOUBLE, esperado STRING, ok BOOLEAN,
      critico BOOLEAN, ts TIMESTAMP
    ) COMMENT 'Metricas y chequeos de calidad de cada ejecucion.'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.ops.acl_ccaa (principal STRING, id_ccaa STRING)
      COMMENT 'Mapeo usuario -> CCAA para el row filter. Se rellena a mano; * = todas.'""",
    f"""CREATE TABLE IF NOT EXISTS {CAT}.ops.ref_ccaa (id_ccaa STRING NOT NULL, ccaa STRING)
      COMMENT 'Codigos IDCCAA del MITECO (07 = Castilla-La Mancha, 08 = Castilla y Leon; no es el orden INE).'""",
]
for sentencia in DDL:
    spark.sql(sentencia)
print(f"{len(DDL)} sentencias DDL aplicadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Referencia de CCAA
# MAGIC Se lee de `ref/ccaa.csv` del Volume. Si no existe, se escribe desde estos valores (los mismos que
# MAGIC `data/ref/ccaa.csv`, comprobados contra `Listados/ComunidadesAutonomas/` de la API).

# COMMAND ----------

CCAA = [
    ("01", "Andalucía"), ("02", "Aragón"), ("03", "Principado de Asturias"), ("04", "Illes Balears"),
    ("05", "Canarias"), ("06", "Cantabria"), ("07", "Castilla-La Mancha"), ("08", "Castilla y León"),
    ("09", "Cataluña"), ("10", "Comunitat Valenciana"), ("11", "Extremadura"), ("12", "Galicia"),
    ("13", "Comunidad de Madrid"), ("14", "Región de Murcia"), ("15", "Comunidad Foral de Navarra"),
    ("16", "País Vasco"), ("17", "La Rioja"), ("18", "Ceuta"), ("19", "Melilla"),
]
ruta_csv = f"{VOL}/ref/ccaa.csv"
try:
    dbutils.fs.ls(ruta_csv)
except Exception:  # noqa: BLE001
    dbutils.fs.put(ruta_csv, "id_ccaa,ccaa\n" + "\n".join(f"{c},{n}" for c, n in CCAA) + "\n", overwrite=False)

(spark.read.option("header", True).option("encoding", "UTF-8").schema("id_ccaa STRING, ccaa STRING")
 .csv(ruta_csv).createOrReplaceTempView("src_ccaa"))
spark.sql(f"""
MERGE INTO {CAT}.ops.ref_ccaa t USING src_ccaa s ON t.id_ccaa = s.id_ccaa
WHEN MATCHED AND NOT (t.ccaa <=> s.ccaa) THEN UPDATE SET t.ccaa = s.ccaa
WHEN NOT MATCHED THEN INSERT (id_ccaa, ccaa) VALUES (s.id_ccaa, s.ccaa)
""")
display(spark.table(f"{CAT}.ops.ref_ccaa").orderBy("id_ccaa"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_fecha (2026-01-01 .. 2026-12-31)

# COMMAND ----------

spark.sql(f"""
MERGE INTO {CAT}.gold.dim_fecha t
USING (
  WITH d AS (SELECT explode(sequence(DATE'2026-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS fecha),
  i AS (SELECT fecha, ((dayofweek(fecha) + 5) % 7) + 1 AS dia_semana FROM d)
  SELECT fecha, year(fecha) AS anio, month(fecha) AS mes, day(fecha) AS dia, dia_semana,
         CASE dia_semana WHEN 1 THEN 'lunes' WHEN 2 THEN 'martes' WHEN 3 THEN 'miercoles' WHEN 4 THEN 'jueves'
                         WHEN 5 THEN 'viernes' WHEN 6 THEN 'sabado' ELSE 'domingo' END AS nombre_dia,
         weekofyear(fecha) AS semana_iso,
         year(date_add(fecha, 4 - dia_semana)) AS anio_iso,
         dia_semana >= 6 AS es_fin_de_semana
  FROM i
) s ON t.fecha = s.fecha
WHEN NOT MATCHED THEN INSERT *
""")
display(spark.sql(f"SELECT count(*) AS dias, min(fecha), max(fecha) FROM {CAT}.gold.dim_fecha"))
display(spark.sql(f"SELECT * FROM {CAT}.gold.dim_fecha WHERE fecha BETWEEN '2026-11-16' AND '2026-11-23'"))

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CAT}.gold"))
display(spark.sql(f"SHOW TABLES IN {CAT}.ops"))
