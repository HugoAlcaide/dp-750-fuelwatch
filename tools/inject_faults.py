"""Genera la Carga 2 (y la Carga 3) a partir de snapshots reales descargados.

Determinista: misma semilla + mismos ficheros de entrada = mismas salidas y mismo expected.
Uso (PowerShell, desde la raiz del repo):
    python tools/inject_faults.py carga2 --base data/landing --salida data/inyeccion --fecha 2026-11-23
    python tools/inject_faults.py carga3 --base data/landing --salida data/inyeccion --fecha 2026-11-24 --n 500
Las salidas replican la estructura del Volume: <salida>/inbox/fecha=AAAA-MM-DD/<fichero>.json
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import random
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from fuelwatch.parsing import clave_real, normalizar_clave  # noqa: E402

SEMILLA = 750
ROTULO_DEMO = "FUELWATCH DEMO SCD2"
PRODUCTO_NUEVO = "Precio Gasolina Sintética"
N_DUPLICADOS = 3
N_CORRECCIONES = 2
N_DRIFT = 10
DELTA_CORRECCION = 0.050


def ruta_snapshot(base: Path, d: date) -> Path:
    return base / f"fecha={d.isoformat()}" / f"estaciones_{d:%Y%m%d}.json"


def ruta_salida(salida: Path, d: date, nombre: str) -> Path:
    p = salida / "inbox" / f"fecha={d.isoformat()}" / nombre
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def leer(p: Path) -> dict:
    return json.loads(p.read_bytes().decode("utf-8-sig"))


def escribir(p: Path, doc: dict, compacto: bool = False) -> None:
    if compacto:
        texto = json.dumps(doc, ensure_ascii=False, separators=(",", ":"))
    else:
        texto = json.dumps(doc, ensure_ascii=False, indent=1)
    p.write_text(texto, encoding="utf-8")


def k(est: dict, normalizada: str) -> str:
    real = clave_real(est, normalizada)
    if real is None:
        raise KeyError(f"la estacion no tiene la clave {normalizada}")
    return real


def precios_no_vacios(est: dict) -> int:
    return sum(1 for c, v in est.items() if normalizar_clave(c).startswith("precio_") and str(v).strip() != "")


def tiene_precio(est: dict, producto: str) -> bool:
    c = clave_real(est, f"precio_{producto}")
    return c is not None and str(est[c]).strip() not in ("",)


def elegir(estaciones: list[dict], rng: random.Random, n: int, usadas: set[str], filtro) -> list[dict]:
    candidatas = [e for e in estaciones if e[k(e, "ideess")] not in usadas and filtro(e)]
    candidatas.sort(key=lambda e: e[k(e, "ideess")])
    elegidas = rng.sample(candidatas, n)
    usadas.update(e[k(e, "ideess")] for e in elegidas)
    return elegidas


def carga2(base: Path, salida: Path, fecha: date) -> dict:
    rng = random.Random(SEMILLA)
    doc = leer(ruta_snapshot(base, fecha))
    estaciones = doc["ListaEESSPrecio"]
    usadas: set[str] = set()
    exp: dict = {"semilla": SEMILLA, "fecha": fecha.isoformat(), "estaciones_originales": len(estaciones)}

    # 1. Corruptos (5): N/D, 0,000, 9,999, IDEESS vacio, latitud fuera de Espana
    a, = elegir(estaciones, rng, 1, usadas, lambda e: tiene_precio(e, "gasoleo_a"))
    a[k(a, "precio_gasoleo_a")] = "N/D"
    b, c = elegir(estaciones, rng, 2, usadas, lambda e: tiene_precio(e, "gasolina_95_e5"))
    b[k(b, "precio_gasolina_95_e5")] = "0,000"
    c[k(c, "precio_gasolina_95_e5")] = "9,999"
    d, = elegir(estaciones, rng, 1, usadas, lambda e: precios_no_vacios(e) > 0)
    id_d = d[k(d, "ideess")]
    d[k(d, "ideess")] = ""
    e, = elegir(estaciones, rng, 1, usadas, lambda e: precios_no_vacios(e) > 0)
    e[k(e, "latitud")] = "99,000000"
    exp["cuarentena"] = {
        "precio_no_numerico": 1,
        "precio_fuera_de_rango": 2,
        "clave_invalida": precios_no_vacios(d),
        "total_filas": 3 + precios_no_vacios(d),
        "estaciones": {"N/D": a[k(a, "ideess")], "0,000": b[k(b, "ideess")], "9,999": c[k(c, "ideess")],
                       "ideess_vacio_era": id_d},
    }
    exp["aviso_coordenadas"] = {"id_estacion": e[k(e, "ideess")], "filas_precio": precios_no_vacios(e)}

    # 2. Cambio de rotulo (SCD2)
    f, = elegir(estaciones, rng, 1, usadas, lambda e: str(e.get(k(e, "idccaa"))) == "13")
    exp["scd2"] = {"id_estacion": f[k(f, "ideess")], "rotulo_anterior": f[k(f, "rotulo")], "rotulo_nuevo": ROTULO_DEMO}
    f[k(f, "rotulo")] = ROTULO_DEMO

    # 3. Schema drift: producto nuevo en N_DRIFT estaciones
    drift = elegir(estaciones, rng, N_DRIFT, usadas, lambda e: True)
    for est in estaciones:
        est.setdefault(PRODUCTO_NUEVO, "")
    for est in drift:
        est[PRODUCTO_NUEVO] = "1,999"
    exp["schema_drift"] = {"clave": PRODUCTO_NUEVO, "id_producto": normalizar_clave(PRODUCTO_NUEVO)[len("precio_"):],
                           "filas": N_DRIFT}

    # 4. Duplicados exactos dentro del fichero
    dups = elegir(estaciones, rng, N_DUPLICADOS, usadas, lambda e: True)
    estaciones.extend(copy.deepcopy(x) for x in dups)
    exp["duplicados_en_fichero"] = {"estaciones": [x[k(x, "ideess")] for x in dups], "filas_extra_bronze": N_DUPLICADOS}
    exp["estaciones_en_fichero"] = len(estaciones)
    escribir(ruta_salida(salida, fecha, f"estaciones_{fecha:%Y%m%d}.json"), doc)

    # 5. Correcciones de precio del dia anterior (fichero parcial)
    ayer = fecha - timedelta(days=1)
    doc_ayer = leer(ruta_snapshot(base, ayer))
    elegidas = elegir(doc_ayer["ListaEESSPrecio"], rng, N_CORRECCIONES, usadas, lambda e: tiene_precio(e, "gasoleo_a"))
    corr, filas = [], []
    for est in elegidas:
        nueva = copy.deepcopy(est)
        clave = k(nueva, "precio_gasoleo_a")
        anterior = float(nueva[clave].replace(",", "."))
        nueva[clave] = f"{anterior + DELTA_CORRECCION:.3f}".replace(".", ",")
        corr.append(nueva)
        filas.append({"id_estacion": nueva[k(nueva, "ideess")], "producto": "gasoleo_a",
                      "precio_anterior": round(anterior, 3), "precio_nuevo": round(anterior + DELTA_CORRECCION, 3)})
    doc_corr = {k2: v for k2, v in doc_ayer.items() if k2 != "ListaEESSPrecio"}
    doc_corr["ListaEESSPrecio"] = corr
    escribir(ruta_salida(salida, ayer, f"correcciones_{ayer:%Y%m%d}_01.json"), doc_corr)
    exp["correcciones"] = {"fecha": ayer.isoformat(), "filas_actualizadas": N_CORRECCIONES, "detalle": filas}

    # 6. Reenvio re-serializado (mismo contenido, distinto sha256) -> el MERGE debe insertar 0
    d2 = fecha - timedelta(days=2)
    reenvio = ruta_salida(salida, d2, f"estaciones_{d2:%Y%m%d}_reenvio.json")
    escribir(reenvio, leer(ruta_snapshot(base, d2)), compacto=True)
    exp["reenvio"] = {"fecha": d2.isoformat(), "filas_insertadas_esperadas": 0, "filas_actualizadas_esperadas": 0}

    # 7. Copia byte a byte de un fichero ya aceptado -> T1 lo rechaza como duplicado_exacto (aviso)
    d3 = fecha - timedelta(days=3)
    origen = ruta_snapshot(base, d3)
    destino = ruta_salida(salida, d3, origen.name)
    shutil.copyfile(origen, destino)
    exp["copia_exacta"] = {"fecha": d3.isoformat(), "sha256": hashlib.sha256(origen.read_bytes()).hexdigest(),
                           "estado_esperado": "RECHAZADO", "motivo": "duplicado_exacto", "bloqueante": False}
    return exp


def carga3(base: Path, salida: Path, fecha: date, n: int) -> dict:
    origen = ruta_snapshot(base, fecha)
    if not origen.exists():  # si aun no existe ese dia, se trunca el ultimo disponible
        origen = sorted(base.glob("fecha=*/estaciones_*.json"))[-1]
    doc = leer(origen)
    doc["ListaEESSPrecio"] = doc["ListaEESSPrecio"][:n]
    escribir(ruta_salida(salida, fecha, f"estaciones_{fecha:%Y%m%d}.json"), doc)
    return {"fecha": fecha.isoformat(), "estaciones": n, "estado_esperado": "RECHAZADO",
            "motivo": "volumen_anomalo", "bloqueante": True, "job_esperado": "FAILED en t1_validar_landing"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("modo", choices=["carga2", "carga3"])
    ap.add_argument("--base", type=Path, default=Path("data/landing"))
    ap.add_argument("--salida", type=Path, default=Path("data/inyeccion"))
    ap.add_argument("--fecha", type=date.fromisoformat, required=True)
    ap.add_argument("--n", type=int, default=500)
    a = ap.parse_args()
    exp = carga2(a.base, a.salida, a.fecha) if a.modo == "carga2" else carga3(a.base, a.salida, a.fecha, a.n)
    destino = a.salida / f"expected_{a.modo}.json"
    destino.write_text(json.dumps(exp, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(exp, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
