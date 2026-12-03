"""Tests con PySpark local (CI en Linux con Java 17). En Windows se saltan por defecto: pytest -m spark."""
import json
from datetime import date

import pytest

pyspark = pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


CLAVES = ["Precio Gasoleo A", "Longitud_x0020__x0028_WGS84_x0029_", "Longitud (WGS84)", "C.P.", "% BioEtanol",
          "_x0025__x0020_Éster_x0020_metílico", "Rótulo", "Remisión", "Precio Gases licuados del petróleo",
          "Precio Diésel Renovable", "IDEESS", "Tipo Venta", "Precio Gasolina Sintética", "Dirección"]


def test_paridad_normalizador_python_sql(spark):
    from pyspark.sql import functions as F

    from fuelwatch import parsing, transform
    df = spark.createDataFrame([(c,) for c in CLAVES], "k STRING")
    filas = df.select("k", F.expr(transform.sql_normalizar_clave("k")).alias("n")).collect()
    assert {r.k: r.n for r in filas} == {c: parsing.normalizar_clave(c) for c in CLAVES}


def test_carga2_de_punta_a_punta(spark, landing, tmp_path):
    import inject_faults

    from fuelwatch import transform
    exp = inject_faults.carga2(landing, tmp_path, date(2026, 11, 23))
    aceptados = [p for p in landing.rglob("*.json") if "2026-11-23" not in str(p)]
    aceptados += [p for p in (tmp_path / "inbox").rglob("*.json") if p.name != "estaciones_20261120.json"]
    raw = (spark.read.format("text").option("wholetext", "true")
           .load([str(p) for p in aceptados]).select("value", "_metadata"))
    brz = transform.bronze_desde_texto(raw)
    cand = transform.candidatos_precio(brz, spark)
    val, qr = transform.validos(cand), transform.cuarentena(cand)

    motivos = {r.motivo: r["count"] for r in qr.filter("fecha = '2026-11-23'").groupBy("motivo").count().collect()}
    esperados = ("precio_no_numerico", "precio_fuera_de_rango", "clave_invalida")
    assert motivos == {k: exp["cuarentena"][k] for k in esperados}
    assert cand.count() == val.count() + qr.count()
    claves = ["id_estacion", "fecha", "id_producto"]
    assert val.count() == val.select(*claves).distinct().count()
    assert val.filter(f"id_producto = '{exp['schema_drift']['id_producto']}'").count() == exp["schema_drift"]["filas"]
    for c in exp["correcciones"]["detalle"]:
        r = val.filter(f"id_estacion = '{c['id_estacion']}' AND fecha = '2026-11-22' AND id_producto = 'gasoleo_a'")
        assert float(r.collect()[0].precio) == pytest.approx(c["precio_nuevo"])
    est = transform.atributos_estacion(brz)
    demo = est.filter(f"id_estacion = '{exp['scd2']['id_estacion']}' AND fecha = '2026-11-23'").collect()[0]
    assert demo.rotulo == exp["scd2"]["rotulo_nuevo"]
    json.dumps(exp)  # serializable
