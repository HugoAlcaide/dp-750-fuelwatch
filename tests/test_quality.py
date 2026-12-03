from fuelwatch import quality


def test_rangos_por_producto():
    assert quality.rango("hidrogeno")[0] > quality.rango("gasoleo_a")[1]  # el H2 va por kg y es mas caro
    assert quality.rango("producto_que_no_existe") == quality.RANGO_DESCONOCIDO
    for _, (_, unidad, lo, hi) in quality.PRODUCTOS.items():
        assert unidad in ("EUR/l", "EUR/kg") and 0 < lo < hi


def test_hay_23_productos_conocidos():
    assert len(quality.PRODUCTOS) == 23


def test_volumen_aceptable():
    hist = [11500, 11510, 11490, 11505, 11495, 11500, 11502]
    assert quality.volumen_aceptable(11450, hist)
    assert not quality.volumen_aceptable(500, hist)
    assert not quality.volumen_aceptable(13000, hist)
    assert quality.volumen_aceptable(11000, [])             # sin historial: suelo absoluto
    assert not quality.volumen_aceptable(500, [])
    assert quality.volumen_aceptable(200, [], minimo_sin_historial=100)  # target demo


def test_expr_motivo_cubre_las_reglas_drop():
    for nombre in ("clave_invalida", "precio_no_numerico", "precio_fuera_de_rango"):
        assert nombre in quality.EXPR_MOTIVO
