"""Colector de snapshots historicos de la API del MITECO.

Descarga EstacionesTerrestresHist/{dd-mm-aaaa}, valida y guarda los bytes tal cual en
<salida>/fecha=AAAA-MM-DD/estaciones_AAAAMMDD.json (misma estructura que el Volume de landing).

Uso (PowerShell, desde la raiz del repo):
    python tools/collector.py --desde 2026-11-16 --hasta 2026-11-23
    python tools/collector.py --ayer
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import requests

BASES = (
    "https://energia.serviciosmin.gob.es/ServiciosRestCarburantes/PreciosCarburantes",
    "https://sedeaplicaciones.minetur.gob.es/ServiciosRESTCarburantes/PreciosCarburantes",
)
USER_AGENT = "FuelWatchES-DP750/0.1 (proyecto academico; datos abiertos MITECO)"
TIMEOUT = 120
ESPERAS = (2, 4, 8)
PAUSA_ENTRE_DIAS = 1.0


class ErrorDescarga(RuntimeError):
    pass


def url_historico(base: str, d: date) -> str:
    return f"{base}/EstacionesTerrestresHist/{d:%d-%m-%Y}"


def ruta_destino(salida: Path, d: date) -> Path:
    return salida / f"fecha={d.isoformat()}" / f"estaciones_{d:%Y%m%d}.json"


def validar(contenido: bytes) -> int:
    """Devuelve el numero de estaciones o lanza ErrorDescarga. El Content-Type puede ser text/html."""
    try:
        doc = json.loads(contenido.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ErrorDescarga(f"json_invalido: {exc}") from exc
    if not isinstance(doc, dict) or doc.get("ResultadoConsulta") != "OK":
        raise ErrorDescarga(f"resultado_no_ok: {doc.get('ResultadoConsulta') if isinstance(doc, dict) else doc!r}")
    lista = doc.get("ListaEESSPrecio")
    if not isinstance(lista, list) or not lista:
        raise ErrorDescarga("lista_vacia")
    return len(lista)


def descargar_dia(d: date, sesion: requests.Session | None = None, dormir=time.sleep) -> tuple[bytes, int]:
    s = sesion or requests.Session()
    errores: list[str] = []
    for base in BASES:
        for intento, espera in enumerate((0, *ESPERAS)):
            if espera:
                dormir(espera)
            try:
                r = s.get(url_historico(base, d), timeout=TIMEOUT, headers={"User-Agent": USER_AGENT})
                r.raise_for_status()
                return r.content, validar(r.content)
            except (requests.RequestException, ErrorDescarga) as exc:
                errores.append(f"{base} intento {intento + 1}: {exc}")
    raise ErrorDescarga(f"no se pudo descargar {d}: " + " | ".join(errores))


def fechas(desde: date, hasta: date) -> list[date]:
    if hasta < desde:
        raise ValueError("--hasta anterior a --desde")
    return [desde + timedelta(days=i) for i in range((hasta - desde).days + 1)]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--desde", type=date.fromisoformat)
    ap.add_argument("--hasta", type=date.fromisoformat)
    ap.add_argument("--ayer", action="store_true")
    ap.add_argument("--salida", type=Path, default=Path("data/landing"))
    ap.add_argument("--sobrescribir", action="store_true")
    a = ap.parse_args(argv)
    if a.ayer:
        dias = [date.today() - timedelta(days=1)]
    elif a.desde:
        dias = fechas(a.desde, a.hasta or a.desde)
    else:
        ap.error("indica --desde/--hasta o --ayer")
    sesion = requests.Session()
    fallos = 0
    for i, d in enumerate(dias):
        destino = ruta_destino(a.salida, d)
        if destino.exists() and not a.sobrescribir:
            print(f"{d} ya existe ({destino}); se omite")
            continue
        if i:
            time.sleep(PAUSA_ENTRE_DIAS)
        try:
            contenido, n = descargar_dia(d, sesion)
        except ErrorDescarga as exc:
            print(f"ERROR {exc}", file=sys.stderr)
            fallos += 1
            continue
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_bytes(contenido)
        print(f"{d} OK {n} estaciones -> {destino}")
    return 1 if fallos else 0


if __name__ == "__main__":
    sys.exit(main())
