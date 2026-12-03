from decimal import Decimal

import pytest

from fuelwatch.parsing import fecha_desde_ruta, normalizar_clave, parse_decimal_es


@pytest.mark.parametrize("entrada,esperado", [
    ("Precio Gasoleo A", "precio_gasoleo_a"),
    ("Precio_x0020_Gasoleo_x0020_A", "precio_gasoleo_a"),
    ("Longitud (WGS84)", "longitud_wgs84"),
    ("Longitud_x0020__x0028_WGS84_x0029_", "longitud_wgs84"),
    ("C.P.", "c_p"),
    ("% BioEtanol", "pct_bioetanol"),
    ("_x0025__x0020_Éster_x0020_metílico", "pct_ester_metilico"),
    ("Rótulo", "rotulo"),
    ("Remisión", "remision"),
    ("Precio Gases licuados del petróleo", "precio_gases_licuados_del_petroleo"),
    ("Precio Diésel Renovable", "precio_diesel_renovable"),
    ("IDEESS", "ideess"),
    ("IDCCAA", "idccaa"),
])
def test_normalizar_clave(entrada, esperado):
    assert normalizar_clave(entrada) == esperado


def test_parse_decimal_es():
    assert parse_decimal_es("1,559") == Decimal("1.559")
    assert parse_decimal_es(" 0,999 ") == Decimal("0.999")
    assert parse_decimal_es("") is None
    assert parse_decimal_es(None) is None
    with pytest.raises(ValueError):
        parse_decimal_es("N/D")


def test_fecha_desde_ruta():
    ruta = "/Volumes/fuelwatch/landing/ficheros/aceptados/fecha=2026-11-23/estaciones_20261123.json"
    assert fecha_desde_ruta(ruta).isoformat() == "2026-11-23"
    with pytest.raises(ValueError):
        fecha_desde_ruta("/Volumes/x/sin_particion.json")
