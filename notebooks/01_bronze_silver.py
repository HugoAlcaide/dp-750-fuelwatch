# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Landing → Bronze → Silver (+ cuarentena)
# MAGIC 1. **Auditoria (T1)**: valida cada fichero de `inbox/` (plano o en `fecha=AAAA-MM-DD/`; nombre, fecha, JSON, volumen,
# MAGIC    tamaño de la correccion, sha256 duplicado), lo mueve a `aceptados/` o `rechazados/` y escribe
# MAGIC    `ops.auditoria_ficheros`. Un rechazo **bloqueante** hace fallar la tarea.
# MAGIC 2. **Bronze**: añade a `bronze.brz_precios_raw` los ficheros aceptados que aun no estan (incremental).
# MAGIC 3. **Silver**: reconstruye `slv_precios`, `slv_estaciones` y `ops.qr_precios_rechazados` aplicando las
# MAGIC    reglas de calidad. Las funciones son copia literal de `src/fuelwatch/transform.py` y `quality.py`
# MAGIC    (probadas con tests en el repo) para que el notebook sea autocontenido.

# COMMAND ----------

dbutils.widgets.text("catalog", "fuelwatch")
dbutils.widgets.text("run_id", "manual")
dbutils.widgets.text("tolerancia_volumen", "0.10")
dbutils.widgets.text("min_estaciones_sin_historial", "9000")
CAT = dbutils.widgets.get("catalog")
RUN_ID = dbutils.widgets.get("run_id")
TOLERANCIA = float(dbutils.widgets.get("tolerancia_volumen"))
MIN_SIN_HISTORIAL = int(dbutils.widgets.get("min_estaciones_sin_historial"))
VOL = f"/Volumes/{CAT}/landing/ficheros"
TAREA = "01_bronze_silver"
try:
    spark.sql("SET TIME ZONE 'UTC'")
except Exception as exc:  # noqa: BLE001
    print(f"AVISO zona horaria: {exc}")
print(CAT, RUN_ID, TOLERANCIA, MIN_SIN_HISTORIAL)

# COMMAND ----------

# ---------- Reglas de calidad (copia de src/fuelwatch/quality.py) ----------
import datetime as dt
import hashlib
import json
import os
import re

from pyspark.sql import Window
from pyspark.sql import functions as F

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
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 27.0, 44.0, -19.0, 5.0
REGLAS_DROP = {
    "clave_valida": "id_estacion IS NOT NULL AND id_estacion <> '' AND fecha IS NOT NULL AND id_producto IS NOT NULL",
    "precio_valido": "precio IS NOT NULL AND precio BETWEEN precio_min AND precio_max",
}
REGLAS_WARN = {"coordenadas_en_espana": "coords_validas", "producto_conocido": "es_conocido"}
EXPR_MOTIVO = (
    "CASE "
    "WHEN NOT (" + REGLAS_DROP["clave_valida"] + ") THEN 'clave_invalida' "
    "WHEN precio IS NULL THEN 'precio_no_numerico' "
    "WHEN NOT (precio BETWEEN precio_min AND precio_max) THEN 'precio_fuera_de_rango' "
    "END"
)
TODAS_PASAN_DROP = " AND ".join(f"({e})" for e in REGLAS_DROP.values())

COLUMNAS_ESTACION = {
    "ideess": "id_estacion", "rotulo": "rotulo", "direccion": "direccion", "c_p": "cp", "localidad": "localidad",
    "municipio": "municipio", "provincia": "provincia", "idmunicipio": "id_municipio",
    "idprovincia": "id_provincia", "idccaa": "id_ccaa", "latitud": "latitud", "longitud_wgs84": "longitud",
    "margen": "margen", "horario": "horario", "tipo_venta": "tipo_venta", "remision": "remision",
    "pct_bioetanol": "pct_bioetanol", "pct_ester_metilico": "pct_ester_metilico",
}
PREFIJO_PRECIO = "precio_"
RE_SNAPSHOT = re.compile(r"^estaciones_(\d{8})(_[a-z0-9]+)?\.json$")
RE_CORRECCION = re.compile(r"^correcciones_(\d{8})_\d{2}\.json$")
RE_FECHA_RUTA = re.compile(r"fecha=(\d{4}-\d{2}-\d{2})")


def volumen_aceptable(n, historial, tolerancia=TOLERANCIA, minimo_sin_historial=MIN_SIN_HISTORIAL):
    if len(historial) < 3:
        return n >= minimo_sin_historial
    s = sorted(historial[-7:])
    mid = len(s) // 2
    mediana = s[mid] if len(s) % 2 else (s[mid - 1] + s[mid]) / 2
    return abs(n - mediana) <= tolerancia * mediana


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
# MAGIC ## 1 · Auditoria de landing (T1)

# COMMAND ----------

def listar_inbox():
    salida = []
    for raiz, _, ficheros in os.walk(f"{VOL}/inbox"):
        for nombre in ficheros:
            salida.append(os.path.join(raiz, nombre))
    return sorted(salida, key=lambda p: (RE_FECHA_RUTA.search(p).group(1) if RE_FECHA_RUTA.search(p) else "", p))


def sha256_fichero(ruta):
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


def validar_fichero(ruta, shas_aceptados, historial_snapshots, ultimo_snapshot):
    """Devuelve (fecha, tipo, sha, n_estaciones, motivo|None, bloqueante)."""
    nombre = os.path.basename(ruta)
    m_fecha = RE_FECHA_RUTA.search(ruta)
    fecha = dt.date.fromisoformat(m_fecha.group(1)) if m_fecha else None
    sha = sha256_fichero(ruta)
    m_snap, m_corr = RE_SNAPSHOT.match(nombre), RE_CORRECCION.match(nombre)
    tipo = "snapshot" if m_snap else ("correccion" if m_corr else None)
    if tipo is None:
        return fecha, tipo, sha, None, "nombre_invalido", True
    if fecha is None:  # subido sin carpeta fecha= (la UI del Volume no sube carpetas): la fecha sale del nombre
        fecha = dt.datetime.strptime((m_snap or m_corr).group(1), "%Y%m%d").date()
    if (m_snap or m_corr).group(1) != fecha.strftime("%Y%m%d"):
        return fecha, tipo, sha, None, "fecha_no_coincide", True
    if sha in shas_aceptados:
        return fecha, tipo, sha, None, "duplicado_exacto", False
    try:
        with open(ruta, "rb") as f:
            doc = json.loads(f.read().decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return fecha, tipo, sha, None, "json_invalido", True
    if not isinstance(doc, dict) or doc.get("ResultadoConsulta") != "OK" or not doc.get("ListaEESSPrecio"):
        return fecha, tipo, sha, None, "resultado_no_ok", True
    n = len(doc["ListaEESSPrecio"])
    if tipo == "snapshot" and not volumen_aceptable(n, historial_snapshots):
        return fecha, tipo, sha, n, "volumen_anomalo", True
    if tipo == "correccion" and (ultimo_snapshot is None or n > 0.01 * ultimo_snapshot):
        return fecha, tipo, sha, n, "correccion_demasiado_grande", True
    return fecha, tipo, sha, n, None, False


aud = f"{CAT}.ops.auditoria_ficheros"
shas_aceptados = {r.sha256 for r in spark.sql(f"SELECT DISTINCT sha256 FROM {aud} WHERE estado = 'ACEPTADO'").collect()}
historial = [r.n_estaciones for r in spark.sql(
    f"SELECT n_estaciones FROM {aud} WHERE estado = 'ACEPTADO' AND tipo_fichero = 'snapshot' "
    f"ORDER BY ts DESC, fecha DESC LIMIT 7").collect()][::-1]

filas_auditoria, bloqueantes = [], []
ahora = dt.datetime.now(dt.UTC).replace(tzinfo=None)
for ruta in listar_inbox():
    fecha, tipo, sha, n, motivo, bloq = validar_fichero(
        ruta, shas_aceptados, historial, historial[-1] if historial else None)
    relativa = ruta.split("/inbox/", 1)[1]                    # fecha=AAAA-MM-DD/fichero.json
    if "/" not in relativa and fecha is not None:             # fichero plano en inbox/
        relativa = f"fecha={fecha.isoformat()}/{relativa}"
    if motivo is None:
        destino = f"{VOL}/aceptados/{relativa}"
        estado = "ACEPTADO"
        shas_aceptados.add(sha)
        if tipo == "snapshot":
            historial.append(n)
    else:
        carpeta, nombre = relativa.rsplit("/", 1) if "/" in relativa else ("sin_fecha", relativa)
        destino = f"{VOL}/rechazados/{carpeta}/{ahora:%Y%m%dT%H%M%S}_{nombre}"
        estado = "RECHAZADO"
        if bloq:
            bloqueantes.append((relativa, motivo))
    dbutils.fs.mv(ruta, destino)
    filas_auditoria.append((relativa, fecha, tipo, sha, n, estado, motivo, bloq, RUN_ID, ahora))
    print(f"{estado:9s} {relativa} n={n} motivo={motivo} bloqueante={bloq}")

if filas_auditoria:
    (spark.createDataFrame(filas_auditoria, "fichero STRING, fecha DATE, tipo_fichero STRING, sha256 STRING, "
                                            "n_estaciones INT, estado STRING, motivo STRING, bloqueante BOOLEAN, "
                                            "run_id STRING, ts TIMESTAMP")
     .write.mode("append").saveAsTable(aud))
registrar("ficheros_en_inbox", len(filas_auditoria), ">= 0", True)
registrar("ficheros_rechazados_bloqueantes", len(bloqueantes), "0", not bloqueantes, critico=True)
volcar_metricas()
display(spark.sql(f"SELECT * FROM {aud} WHERE run_id = '{RUN_ID}' ORDER BY ts DESC, fichero"))

if bloqueantes:
    raise Exception(f"T1: {len(bloqueantes)} fichero(s) rechazado(s) con motivo bloqueante: {bloqueantes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Bronze incremental
# MAGIC Lee como texto completo (`wholetext`) los ficheros ACEPTADOS que no estan aun en bronze y explota
# MAGIC `ListaEESSPrecio` a una fila por estacion, guardando la estacion como `MAP<STRING,STRING>` con las
# MAGIC claves originales (absorbe el schema drift).

# COMMAND ----------

ESQUEMA_JSON = "STRUCT<Fecha: STRING, ListaEESSPrecio: ARRAY<MAP<STRING, STRING>>, ResultadoConsulta: STRING>"
BRZ = f"{CAT}.bronze.brz_precios_raw"


def bronze_desde_texto(df_texto):
    parsed = df_texto.select(
        F.from_json("value", ESQUEMA_JSON).alias("j"),
        F.col("_metadata.file_path").alias("fichero"),
        F.col("_metadata.file_modification_time").alias("fichero_mod_ts"),
    )
    return parsed.select(
        F.to_date(F.regexp_extract("fichero", r"fecha=(\d{4}-\d{2}-\d{2})", 1)).alias("fecha"),
        F.col("j.Fecha").alias("fecha_api"),
        F.explode("j.ListaEESSPrecio").alias("estacion"),
        "fichero",
        "fichero_mod_ts",
        F.when(F.regexp_extract("fichero", r"/(correcciones_)[^/]*$", 1) != "", F.lit("correccion"))
        .otherwise(F.lit("snapshot")).alias("tipo_fichero"),
        F.current_timestamp().alias("ingest_ts"),
    )


en_bronze = {r.rel for r in spark.sql(
    f"SELECT DISTINCT regexp_extract(fichero, '(fecha=[^/]+/[^/]+)$', 1) AS rel FROM {BRZ}").collect()}
pendientes = [r.fichero for r in spark.sql(
    f"SELECT DISTINCT fichero FROM {aud} WHERE estado = 'ACEPTADO' ORDER BY fichero").collect()
    if r.fichero not in en_bronze]
print(f"Ficheros nuevos para bronze: {len(pendientes)}")
for p in pendientes:
    print("  ", p)

if pendientes:
    rutas = [f"{VOL}/aceptados/{p}" for p in pendientes]
    texto = spark.read.format("text").option("wholetext", "true").load(rutas).select("value", "_metadata")
    bronze_desde_texto(texto).write.mode("append").saveAsTable(BRZ)

filas_bronze = spark.sql(f"SELECT count(*) AS n FROM {BRZ}").first().n
registrar("bronze_ficheros_nuevos", len(pendientes), ">= 0", True)
registrar("bronze_filas_total", filas_bronze, "> 0", filas_bronze > 0, critico=True)
display(spark.sql(f"SELECT fecha, tipo_fichero, regexp_extract(fichero, '[^/]+$', 0) AS fichero, count(*) AS filas, "
                  f"max(ingest_ts) AS ingest_ts FROM {BRZ} GROUP BY ALL ORDER BY fecha, fichero"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Silver y cuarentena
# MAGIC Se recalculan completas desde bronze (equivalente a una vista materializada): deduplicacion
# MAGIC (gana la correccion; si no, la ingesta mas reciente), tipado con `try_cast` y reglas de calidad.

# COMMAND ----------

_ACENTOS_DE = "áàäâéèëêíìïîóòöôúùüûñçÁÀÄÂÉÈËÊÍÌÏÎÓÒÖÔÚÙÜÛÑÇ"
_ACENTOS_A = "aaaaeeeeiiiioooouuuuncAAAAEEEEIIIIOOOOUUUUNC"


def sql_normalizar_clave(col):
    s = col
    for cod, car in (("_x0020_", " "), ("_x0028_", "("), ("_x0029_", ")"), ("_x0025_", "%")):
        s = f"replace({s}, '{cod}', '{car}')"
    s = f"replace({s}, '%', ' pct ')"
    s = f"translate({s}, '{_ACENTOS_DE}', '{_ACENTOS_A}')"
    s = f"regexp_replace({s}, '[^0-9A-Za-z]+', '_')"
    s = f"regexp_replace({s}, '^_+|_+$', '')"
    return f"lower({s})"


def decimal_es(nombre_col, tipo="DECIMAL(6,3)"):
    return F.expr(f"try_cast(replace(trim({nombre_col}), ',', '.') AS {tipo})")


def expr_coords_validas():
    return F.expr(f"coalesce(latitud BETWEEN {LAT_MIN} AND {LAT_MAX} AND longitud BETWEEN {LON_MIN} AND {LON_MAX}, false)")


def _normalizar_mapa(df):
    return df.withColumn("e", F.expr(f"transform_keys(estacion, (k, v) -> {sql_normalizar_clave('k')})"))


def _ultimo(df, claves):
    prioridad = F.when(F.col("tipo_fichero") == "correccion", 1).otherwise(0)
    w = Window.partitionBy(*claves).orderBy(
        prioridad.desc(), F.col("ingest_ts").desc(), F.col("fichero_mod_ts").desc(), F.col("fichero").desc())
    clave_nula = " OR ".join(f"{c} IS NULL" for c in claves)
    con_clave = df.filter(f"NOT ({clave_nula})")
    sin_clave = df.filter(clave_nula)
    dedup = con_clave.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    return dedup.unionByName(sin_clave)


def atributos_estacion(df_bronze):
    d = _normalizar_mapa(df_bronze.filter("tipo_fichero = 'snapshot'"))
    cols = [F.nullif(F.trim(F.col("e")[k]), F.lit("")).alias(v) for k, v in COLUMNAS_ESTACION.items()
            if v not in ("latitud", "longitud")]
    d = d.select("fecha", "fichero", "fichero_mod_ts", "tipo_fichero", "ingest_ts", *cols,
                 decimal_es("e['latitud']", "DOUBLE").alias("latitud"),
                 decimal_es("e['longitud_wgs84']", "DOUBLE").alias("longitud"))
    d = d.withColumn("rotulo", F.upper(F.trim("rotulo")))
    d = d.withColumn("coords_validas", expr_coords_validas())
    d = d.withColumn("attr_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("~"))
                     for c in ("rotulo", "direccion", "horario", "margen", "tipo_venta", "remision")]), 256))
    return _ultimo(d, ["id_estacion", "fecha"])


def candidatos_precio(df_bronze):
    d = _normalizar_mapa(df_bronze)
    d = d.select(
        "fecha", "fichero", "fichero_mod_ts", "tipo_fichero", "ingest_ts",
        F.nullif(F.trim(F.col("e")["ideess"]), F.lit("")).alias("id_estacion"),
        F.col("e")["idccaa"].alias("id_ccaa"),
        decimal_es("e['latitud']", "DOUBLE").alias("latitud"),
        decimal_es("e['longitud_wgs84']", "DOUBLE").alias("longitud"),
        F.explode(
            F.map_filter("e", lambda k, v: k.startswith(PREFIJO_PRECIO) & (F.trim(v) != ""))
        ).alias("clave", "precio_raw"),
    )
    d = d.withColumn("id_producto", F.expr(f"substring(clave, {len(PREFIJO_PRECIO) + 1})")).drop("clave")
    d = d.withColumn("precio", decimal_es("precio_raw"))
    d = d.withColumn("coords_validas", expr_coords_validas())
    rangos = spark.createDataFrame(
        [(k, lo, hi) for k, (_, _, lo, hi) in PRODUCTOS.items()],
        "id_producto STRING, precio_min DOUBLE, precio_max DOUBLE")
    lo, hi = RANGO_DESCONOCIDO
    d = d.join(F.broadcast(rangos), "id_producto", "left")
    d = (d.withColumn("es_conocido", F.col("precio_min").isNotNull())
          .withColumn("precio_min", F.coalesce("precio_min", F.lit(lo)).cast("DECIMAL(6,3)"))
          .withColumn("precio_max", F.coalesce("precio_max", F.lit(hi)).cast("DECIMAL(6,3)")))
    return _ultimo(d, ["id_estacion", "fecha", "id_producto"])


bronze = spark.table(BRZ)
COLS_PRECIOS = ["id_estacion", "fecha", "id_producto", "precio", "precio_raw", "id_ccaa", "latitud", "longitud",
                "coords_validas", "es_conocido", "precio_min", "precio_max", "fichero", "fichero_mod_ts",
                "tipo_fichero", "ingest_ts"]
COLS_ESTACIONES = ["id_estacion", "fecha", "rotulo", "direccion", "cp", "localidad", "municipio", "provincia",
                   "id_municipio", "id_provincia", "id_ccaa", "latitud", "longitud", "margen", "horario",
                   "tipo_venta", "remision", "pct_bioetanol", "pct_ester_metilico", "coords_validas", "attr_hash",
                   "fichero", "fichero_mod_ts", "tipo_fichero", "ingest_ts"]

# Los candidatos se materializan en una tabla de trabajo para no recalcular la explosion 3 veces
# (en serverless no hay cache()).
candidatos_precio(bronze).select(*COLS_PRECIOS).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{CAT}.silver.slv_precios_candidatos")
cand = spark.table(f"{CAT}.silver.slv_precios_candidatos")

cand.filter(TODAS_PASAN_DROP).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{CAT}.silver.slv_precios")
(cand.filter(f"NOT coalesce({TODAS_PASAN_DROP}, false)").withColumn("motivo", F.expr(EXPR_MOTIVO))
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CAT}.ops.qr_precios_rechazados"))
atributos_estacion(bronze).select(*COLS_ESTACIONES).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{CAT}.silver.slv_estaciones")

spark.sql(f"COMMENT ON TABLE {CAT}.silver.slv_precios_candidatos IS "
          "'Tabla de trabajo: estacion x producto x fecha antes de aplicar las reglas drop.'")
spark.sql(f"COMMENT ON TABLE {CAT}.silver.slv_precios IS 'Precios validos en formato largo (1 fila por estacion, fecha y producto).'")
spark.sql(f"COMMENT ON TABLE {CAT}.ops.qr_precios_rechazados IS 'Cuarentena: candidatos que no pasan las reglas drop, con motivo.'")
spark.sql(f"COMMENT ON TABLE {CAT}.silver.slv_estaciones IS 'Atributos de estacion por dia (solo snapshots), con attr_hash SCD2.'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Expectations y validacion de silver (T3)

# COMMAND ----------

m = spark.sql(f"""
SELECT count(*) AS candidatos,
       count_if(NOT coalesce({REGLAS_DROP['clave_valida']}, false)) AS falla_clave_valida,
       count_if(coalesce({REGLAS_DROP['clave_valida']}, false) AND NOT coalesce({REGLAS_DROP['precio_valido']}, false))
         AS falla_precio_valido,
       count_if(NOT coords_validas) AS aviso_coordenadas,
       count_if(NOT es_conocido) AS aviso_producto_desconocido
FROM {CAT}.silver.slv_precios_candidatos""").first()
n_validos = spark.table(f"{CAT}.silver.slv_precios").count()
n_cuarentena = spark.table(f"{CAT}.ops.qr_precios_rechazados").count()
registrar("candidatos", m.candidatos, "-", True)
registrar("expectation_drop_clave_valida", m.falla_clave_valida, "filas a cuarentena", True)
registrar("expectation_drop_precio_valido", m.falla_precio_valido, "filas a cuarentena", True)
registrar("expectation_warn_coordenadas_en_espana", m.aviso_coordenadas, "aviso", True)
registrar("expectation_warn_producto_conocido", m.aviso_producto_desconocido, "aviso (schema drift)", True)

# Identidad candidatos = validos + cuarentena, por fecha
descuadres = spark.sql(f"""
SELECT c.fecha, c.n AS candidatos, coalesce(v.n, 0) AS validos, coalesce(q.n, 0) AS cuarentena
FROM (SELECT fecha, count(*) n FROM {CAT}.silver.slv_precios_candidatos GROUP BY fecha) c
LEFT JOIN (SELECT fecha, count(*) n FROM {CAT}.silver.slv_precios GROUP BY fecha) v ON c.fecha <=> v.fecha
LEFT JOIN (SELECT fecha, count(*) n FROM {CAT}.ops.qr_precios_rechazados GROUP BY fecha) q ON c.fecha <=> q.fecha
WHERE c.n <> coalesce(v.n, 0) + coalesce(q.n, 0)""").count()
registrar("identidad_candidatos_validos_cuarentena", descuadres, "0 fechas descuadradas", descuadres == 0, critico=True)

dup = spark.sql(f"""SELECT count(*) - count(DISTINCT id_estacion, fecha, id_producto) AS d
                   FROM {CAT}.silver.slv_precios""").first().d
registrar("unicidad_slv_precios", dup, "0", dup == 0, critico=True)
dup_e = spark.sql(f"""SELECT count(*) - count(DISTINCT id_estacion, fecha) AS d FROM {CAT}.silver.slv_estaciones
                     WHERE id_estacion IS NOT NULL""").first().d
registrar("unicidad_slv_estaciones", dup_e, "0", dup_e == 0, critico=True)
nulos = spark.sql(f"""SELECT count(*) AS n FROM {CAT}.silver.slv_precios
                     WHERE id_estacion IS NULL OR fecha IS NULL OR id_producto IS NULL OR precio IS NULL""").first().n
registrar("claves_nulas_slv_precios", nulos, "0", nulos == 0, critico=True)
faltan = spark.sql(f"""SELECT count(*) AS n FROM (
    SELECT DISTINCT fecha FROM {aud} WHERE estado = 'ACEPTADO' AND tipo_fichero = 'snapshot'
    EXCEPT SELECT DISTINCT fecha FROM {CAT}.silver.slv_estaciones)""").first().n
registrar("fechas_aceptadas_sin_silver", faltan, "0", faltan == 0, critico=True)

criticos_ko = [x for x in METRICAS if x[6] and not x[5]]
volcar_metricas()
print(f"validos={n_validos} cuarentena={n_cuarentena}")
display(spark.sql(f"SELECT chequeo, valor, esperado, ok, critico FROM {CAT}.ops.dq_metricas "
                  f"WHERE run_id = '{RUN_ID}' AND tarea = '{TAREA}' ORDER BY ts"))
display(spark.sql(f"SELECT fecha, motivo, id_producto, count(*) AS filas FROM {CAT}.ops.qr_precios_rechazados "
                  f"GROUP BY ALL ORDER BY fecha, motivo"))
if criticos_ko:
    raise Exception(f"T3: chequeos criticos KO: {[x[2] for x in criticos_ko]}")
