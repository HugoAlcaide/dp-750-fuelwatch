"""Transformaciones PySpark reutilizadas por el pipeline (SDP) y por los tests locales."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from fuelwatch import quality
from fuelwatch.parsing import COLUMNAS_ESTACION, PREFIJO_PRECIO

ESQUEMA_JSON = "STRUCT<Fecha: STRING, ListaEESSPrecio: ARRAY<MAP<STRING, STRING>>, ResultadoConsulta: STRING>"

_ACENTOS_DE = "áàäâéèëêíìïîóòöôúùüûñçÁÀÄÂÉÈËÊÍÌÏÎÓÒÖÔÚÙÜÛÑÇ"
_ACENTOS_A = "aaaaeeeeiiiioooouuuuncAAAAEEEEIIIIOOOOUUUUNC"


def sql_normalizar_clave(col: str) -> str:
    """Equivalente SQL de parsing.normalizar_clave (paridad cubierta por tests)."""
    s = col
    for cod, car in (("_x0020_", " "), ("_x0028_", "("), ("_x0029_", ")"), ("_x0025_", "%")):
        s = f"replace({s}, '{cod}', '{car}')"
    s = f"replace({s}, '%', ' pct ')"
    s = f"translate({s}, '{_ACENTOS_DE}', '{_ACENTOS_A}')"
    s = f"regexp_replace({s}, '[^0-9A-Za-z]+', '_')"
    s = f"regexp_replace({s}, '^_+|_+$', '')"
    return f"lower({s})"


def decimal_es(nombre_col: str, tipo: str = "DECIMAL(6,3)") -> Column:
    """'1,559' -> 1.559 ; '' / 'N/D' -> NULL (try_cast, ANSI-safe)."""
    return F.expr(f"try_cast(replace(trim({nombre_col}), ',', '.') AS {tipo})")


def bronze_desde_texto(df_texto: DataFrame) -> DataFrame:
    """Entrada: Auto Loader en formato texto (wholetext) con columnas value y _metadata."""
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


def expr_coords_validas() -> Column:
    return F.expr(
        f"coalesce(latitud BETWEEN {quality.LAT_MIN} AND {quality.LAT_MAX} "
        f"AND longitud BETWEEN {quality.LON_MIN} AND {quality.LON_MAX}, false)")


def _normalizar_mapa(df: DataFrame) -> DataFrame:
    return df.withColumn("e", F.expr(f"transform_keys(estacion, (k, v) -> {sql_normalizar_clave('k')})"))


def _ultimo(df: DataFrame, claves: list[str]) -> DataFrame:
    """Deduplica por clave: gana una correccion; si no, la ingesta mas reciente.
    Las filas con clave nula no se deduplican (tienen que llegar todas a cuarentena)."""
    prioridad = F.when(F.col("tipo_fichero") == "correccion", 1).otherwise(0)
    w = Window.partitionBy(*claves).orderBy(
        prioridad.desc(), F.col("ingest_ts").desc(), F.col("fichero_mod_ts").desc(), F.col("fichero").desc())
    clave_nula = " OR ".join(f"{c} IS NULL" for c in claves)
    con_clave = df.filter(f"NOT ({clave_nula})")
    sin_clave = df.filter(clave_nula)
    dedup = con_clave.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    return dedup.unionByName(sin_clave)


def atributos_estacion(df_bronze: DataFrame) -> DataFrame:
    """silver.slv_estaciones: 1 fila por (id_estacion, fecha), solo ficheros snapshot."""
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


def candidatos_precio(df_bronze: DataFrame, spark: SparkSession) -> DataFrame:
    """Formato largo (estacion x producto x fecha) con todo lo necesario para las reglas."""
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
        [(k, lo, hi) for k, (_, _, lo, hi) in quality.PRODUCTOS.items()],
        "id_producto STRING, precio_min DOUBLE, precio_max DOUBLE")
    lo, hi = quality.RANGO_DESCONOCIDO
    d = d.join(F.broadcast(rangos), "id_producto", "left")
    d = (d.withColumn("es_conocido", F.col("precio_min").isNotNull())
          .withColumn("precio_min", F.coalesce("precio_min", F.lit(lo)).cast("DECIMAL(6,3)"))
          .withColumn("precio_max", F.coalesce("precio_max", F.lit(hi)).cast("DECIMAL(6,3)")))
    return _ultimo(d, ["id_estacion", "fecha", "id_producto"])


def validos(df_cand: DataFrame) -> DataFrame:
    return df_cand.filter(quality.todas_pasan_drop())


def cuarentena(df_cand: DataFrame) -> DataFrame:
    return (df_cand.filter(f"NOT coalesce({quality.todas_pasan_drop()}, false)")
            .withColumn("motivo", F.expr(quality.EXPR_MOTIVO)))
