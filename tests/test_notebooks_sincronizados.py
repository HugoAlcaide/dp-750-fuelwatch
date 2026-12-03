"""Los notebooks son autocontenidos (copian reglas de src/): este test impide que se desincronicen."""
from __future__ import annotations

import ast
import csv
from pathlib import Path

import pytest

from fuelwatch import parsing, quality

RAIZ = Path(__file__).resolve().parents[1]
NB = RAIZ / "notebooks"


def _asignaciones(ruta: Path) -> dict[str, object]:
    arbol = ast.parse(ruta.read_text(encoding="utf-8"))
    salida: dict[str, object] = {}
    for nodo in arbol.body:
        if isinstance(nodo, ast.Assign) and len(nodo.targets) == 1 and isinstance(nodo.targets[0], ast.Name):
            try:
                salida[nodo.targets[0].id] = ast.literal_eval(nodo.value)
            except ValueError:
                pass
    return salida


@pytest.mark.parametrize("nombre", ["01_bronze_silver.py", "02_gold_merge.py"])
def test_productos_y_rangos_iguales_que_quality(nombre):
    a = _asignaciones(NB / nombre)
    assert a["PRODUCTOS"] == quality.PRODUCTOS
    assert a["RANGO_DESCONOCIDO"] == quality.RANGO_DESCONOCIDO


def test_reglas_y_columnas_iguales():
    a = _asignaciones(NB / "01_bronze_silver.py")
    assert a["REGLAS_DROP"] == quality.REGLAS_DROP
    assert a["REGLAS_WARN"] == quality.REGLAS_WARN
    assert a["COLUMNAS_ESTACION"] == parsing.COLUMNAS_ESTACION
    assert a["PREFIJO_PRECIO"] == parsing.PREFIJO_PRECIO


def test_ccaa_del_setup_igual_que_csv():
    with (RAIZ / "data" / "ref" / "ccaa.csv").open(encoding="utf-8") as f:
        ref = [(r["id_ccaa"], r["ccaa"]) for r in csv.DictReader(f)]
    assert _asignaciones(NB / "00_setup.py")["CCAA"] == ref


def test_cabecera_databricks():
    for ruta in sorted(NB.glob("*.py")):
        assert ruta.read_text(encoding="utf-8").startswith("# Databricks notebook source\n"), ruta.name
