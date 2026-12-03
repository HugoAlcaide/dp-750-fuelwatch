"""Utilidades puras (sin Spark) para el feed de carburantes del MITECO."""
from __future__ import annotations

import re
import unicodedata
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

_XML_ESCAPE = re.compile(r"_x([0-9A-Fa-f]{4})_")
_NO_ALNUM = re.compile(r"[^0-9A-Za-z]+")
_FECHA_RUTA = re.compile(r"fecha=(\d{4}-\d{2}-\d{2})")

# Clave normalizada de la API -> columna de silver
COLUMNAS_ESTACION = {
    "ideess": "id_estacion",
    "rotulo": "rotulo",
    "direccion": "direccion",
    "c_p": "cp",
    "localidad": "localidad",
    "municipio": "municipio",
    "provincia": "provincia",
    "idmunicipio": "id_municipio",
    "idprovincia": "id_provincia",
    "idccaa": "id_ccaa",
    "latitud": "latitud",
    "longitud_wgs84": "longitud",
    "margen": "margen",
    "horario": "horario",
    "tipo_venta": "tipo_venta",
    "remision": "remision",
    "pct_bioetanol": "pct_bioetanol",
    "pct_ester_metilico": "pct_ester_metilico",
}
PREFIJO_PRECIO = "precio_"


def normalizar_clave(clave: str) -> str:
    """'Precio Gasoleo A' -> 'precio_gasoleo_a'; 'Longitud_x0020__x0028_WGS84_x0029_' -> 'longitud_wgs84'."""
    s = _XML_ESCAPE.sub(lambda m: chr(int(m.group(1), 16)), clave)
    s = s.replace("%", " pct ")
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")
    return _NO_ALNUM.sub("_", s).strip("_").lower()


def parse_decimal_es(valor: str | None) -> Decimal | None:
    """'1,559' -> Decimal('1.559'). Vacio -> None. No numerico ('N/D') -> ValueError."""
    if valor is None or valor.strip() == "":
        return None
    try:
        return Decimal(valor.strip().replace(",", "."))
    except InvalidOperation as exc:
        raise ValueError(f"valor no numerico: {valor!r}") from exc


def fecha_desde_ruta(ruta: str) -> date:
    m = _FECHA_RUTA.search(ruta)
    if not m:
        raise ValueError(f"ruta sin particion fecha=: {ruta}")
    return datetime.strptime(m.group(1), "%Y-%m-%d").date()


def clave_real(estacion: dict, normalizada: str) -> str | None:
    """Devuelve la clave original de un dict de estacion cuyo nombre normalizado coincide."""
    for k in estacion:
        if normalizar_clave(k) == normalizada:
            return k
    return None
