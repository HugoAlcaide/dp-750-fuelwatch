"""Genera snapshots con la misma forma que la API del MITECO (claves reales, coma decimal). Sin red."""
from __future__ import annotations

import json
import random
from datetime import date, timedelta
from pathlib import Path

PRODUCTOS_API = [
    "Adblue", "Amoniaco", "Biodiesel", "Bioetanol", "Biogas Natural Comprimido", "Biogas Natural Licuado",
    "Diésel Renovable", "Gas Natural Comprimido", "Gas Natural Licuado", "Gases licuados del petróleo",
    "Gasoleo A", "Gasoleo B", "Gasoleo Premium", "Gasolina 95 E10", "Gasolina 95 E25", "Gasolina 95 E5",
    "Gasolina 95 E5 Premium", "Gasolina 95 E85", "Gasolina 98 E10", "Gasolina 98 E5", "Gasolina Renovable",
    "Hidrogeno", "Metanol",
]


def _es(x: float, dec: int = 3) -> str:
    return f"{x:.{dec}f}".replace(".", ",")


def generar(base: Path, desde: date, dias: int, n_estaciones: int = 300, semilla: int = 1) -> list[Path]:
    rnd = random.Random(semilla)
    estaciones = [{
        "C.P.": "28001", "Dirección": f"CALLE {i}", "Horario": "L-D: 24H", "Latitud": "40,416775",
        "Localidad": "MADRID", "Longitud (WGS84)": "-3,703790", "Margen": "D", "Municipio": "Madrid",
        "Provincia": "MADRID", "Remisión": "dm", "Rótulo": rnd.choice(["REPSOL", "CEPSA", "BP", "GALP", "BALLENOIL"]),
        "Tipo Venta": "P", "% BioEtanol": "0,0", "% Éster metílico": "0,0", "IDEESS": str(1000 + i),
        "IDMunicipio": "4354", "IDProvincia": "28", "IDCCAA": rnd.choice(["13", "13", "09", "01"]),
    } for i in range(n_estaciones)]
    rutas = []
    for n in range(dias):
        d = desde + timedelta(days=n)
        lista = []
        for s in estaciones:
            e = dict(s)
            e.update({f"Precio {p}": "" for p in PRODUCTOS_API})
            e["Precio Gasoleo A"] = _es(1.4 + rnd.random() * 0.2)
            e["Precio Gasolina 95 E5"] = _es(1.5 + rnd.random() * 0.2)
            if rnd.random() < 0.3:
                e["Precio Gasolina 98 E5"] = _es(1.7 + rnd.random() * 0.2)
            lista.append(e)
        p = base / f"fecha={d.isoformat()}" / f"estaciones_{d:%Y%m%d}.json"
        p.parent.mkdir(parents=True, exist_ok=True)
        doc = {"Fecha": f"{d:%d/%m/%Y} 23:50:00", "ListaEESSPrecio": lista,
               "Nota": "Archivo de todos los productos", "ResultadoConsulta": "OK"}
        p.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
        rutas.append(p)
    return rutas
