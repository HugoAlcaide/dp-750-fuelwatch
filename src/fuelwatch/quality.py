"""Reglas de calidad como datos: una sola fuente para pipeline, tests y documentacion."""
from __future__ import annotations

# id_producto: (nombre, unidad, precio_min, precio_max)
# Valores iniciales: RECALIBRAR con percentiles p0.1 / p99.9 de la Carga 1 (fase F5).
PRODUCTOS: dict[str, tuple[str, str, float, float]] = {
    "adblue": ("AdBlue", "EUR/l", 0.30, 3.00),
    "amoniaco": ("Amoniaco", "EUR/kg", 0.20, 6.00),  # VERIFICAR unidad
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
    "metanol": ("Metanol", "EUR/l", 0.20, 6.00),  # VERIFICAR unidad
}
RANGO_DESCONOCIDO: tuple[float, float] = (0.30, 5.00)

LAT_MIN, LAT_MAX = 27.0, 44.0
LON_MIN, LON_MAX = -19.0, 5.0

# Expectations del pipeline (expresiones SQL sobre la vista de candidatos de silver)
REGLAS_DROP: dict[str, str] = {
    "clave_valida": "id_estacion IS NOT NULL AND id_estacion <> '' AND fecha IS NOT NULL AND id_producto IS NOT NULL",
    "precio_valido": "precio IS NOT NULL AND precio BETWEEN precio_min AND precio_max",
}
REGLAS_WARN: dict[str, str] = {
    "coordenadas_en_espana": "coords_validas",
    "producto_conocido": "es_conocido",
}

# Motivo de cuarentena (el orden importa: primera regla que falla)
EXPR_MOTIVO = (
    "CASE "
    "WHEN NOT (" + REGLAS_DROP["clave_valida"] + ") THEN 'clave_invalida' "
    "WHEN precio IS NULL THEN 'precio_no_numerico' "
    "WHEN NOT (precio BETWEEN precio_min AND precio_max) THEN 'precio_fuera_de_rango' "
    "END"
)

TOLERANCIA_VOLUMEN = 0.10  # +-10 % sobre la mediana de los ultimos 7 snapshots aceptados
MIN_ESTACIONES_SIN_HISTORIAL = 9000  # el target demo (data/sample) lo baja a 100


def rango(id_producto: str) -> tuple[float, float]:
    if id_producto in PRODUCTOS:
        _, _, lo, hi = PRODUCTOS[id_producto]
        return lo, hi
    return RANGO_DESCONOCIDO


def todas_pasan_drop() -> str:
    return " AND ".join(f"({e})" for e in REGLAS_DROP.values())


def volumen_aceptable(n: int, historial: list[int], tolerancia: float = TOLERANCIA_VOLUMEN,
                      minimo_sin_historial: int = MIN_ESTACIONES_SIN_HISTORIAL) -> bool:
    if len(historial) < 3:
        return n >= minimo_sin_historial
    s = sorted(historial[-7:])
    mid = len(s) // 2
    mediana = s[mid] if len(s) % 2 else (s[mid - 1] + s[mid]) / 2
    return abs(n - mediana) <= tolerancia * mediana
