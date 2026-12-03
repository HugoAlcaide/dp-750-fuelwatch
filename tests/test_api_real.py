"""Contrato con la API real: muestra de 40 estaciones del 22-nov-2026 (EstacionesTerrestresHist)."""
from __future__ import annotations

import csv
import json
from pathlib import Path

from fuelwatch import quality
from fuelwatch.parsing import COLUMNAS_ESTACION, PREFIJO_PRECIO, normalizar_clave, parse_decimal_es

RAIZ = Path(__file__).resolve().parents[1]
MUESTRA = RAIZ / "tests" / "fixtures" / "real" / "estaciones_20261122_muestra.json"
CCAA = RAIZ / "data" / "ref" / "ccaa.csv"


def _doc() -> dict:
    return json.loads(MUESTRA.read_bytes().decode("utf-8-sig"))


def test_cabecera_real():
    doc = _doc()
    assert doc["ResultadoConsulta"] == "OK"
    assert doc["Fecha"].startswith("22/11/2026")
    assert set(doc) == {"Fecha", "ListaEESSPrecio", "Nota", "ResultadoConsulta"}


def test_claves_reales_con_espacios_y_41_por_estacion():
    for e in _doc()["ListaEESSPrecio"]:
        assert len(e) == 41
        assert "Precio Gasoleo A" in e and "Longitud (WGS84)" in e  # forma con espacios, no _x0020_
        assert all(isinstance(v, str) for v in e.values())


def test_todas_las_claves_se_reconocen():
    e = _doc()["ListaEESSPrecio"][0]
    normalizadas = {normalizar_clave(k) for k in e}
    assert set(COLUMNAS_ESTACION) <= normalizadas
    productos = {k[len(PREFIJO_PRECIO):] for k in normalizadas if k.startswith(PREFIJO_PRECIO)}
    assert productos == set(quality.PRODUCTOS)


def test_decimales_con_coma_y_coordenadas_en_espana():
    for e in _doc()["ListaEESSPrecio"]:
        lat = float(parse_decimal_es(e["Latitud"]))
        lon = float(parse_decimal_es(e["Longitud (WGS84)"]))
        assert quality.LAT_MIN <= lat <= quality.LAT_MAX and quality.LON_MIN <= lon <= quality.LON_MAX
        for k, v in e.items():
            if normalizar_clave(k).startswith(PREFIJO_PRECIO) and v.strip():
                assert "," in v and parse_decimal_es(v) > 0


def test_idccaa_codigos_miteco_en_ccaa_csv():
    with CCAA.open(encoding="utf-8") as f:
        ref = {r["id_ccaa"]: r["ccaa"] for r in csv.DictReader(f)}
    assert len(ref) == 19
    estaciones = _doc()["ListaEESSPrecio"]
    assert {e["IDCCAA"] for e in estaciones} == set(ref)
    # El MITECO NO usa el orden INE en 07/08: 07 = Castilla-La Mancha, 08 = Castilla y Leon
    provincias = {(e["IDCCAA"], e["Provincia"]) for e in estaciones}
    assert all(p == "MADRID" for c, p in provincias if c == "13")
    assert ref["07"] == "Castilla-La Mancha" and ref["08"] == "Castilla y León"


def test_ids_con_ceros_a_la_izquierda_se_conservan():
    cps = [e["C.P."] for e in _doc()["ListaEESSPrecio"]]
    assert any(cp.startswith("0") for cp in cps)
    assert all(len(cp) == 5 for cp in cps)
