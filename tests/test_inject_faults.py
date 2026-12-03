import hashlib
import json
from datetime import date

import inject_faults


def _hashes(carpeta):
    return {p.relative_to(carpeta).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(carpeta.rglob("*.json"))}


def test_carga2_es_determinista(landing, tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    ea = inject_faults.carga2(landing, a, date(2026, 11, 23))
    eb = inject_faults.carga2(landing, b, date(2026, 11, 23))
    assert ea == eb
    assert _hashes(a / "inbox") == _hashes(b / "inbox")


def test_carga2_contenido(landing, tmp_path):
    exp = inject_faults.carga2(landing, tmp_path, date(2026, 11, 23))
    assert exp["estaciones_en_fichero"] == exp["estaciones_originales"] + inject_faults.N_DUPLICADOS
    assert exp["cuarentena"]["total_filas"] == 3 + exp["cuarentena"]["clave_invalida"]
    nombres = sorted(p.name for p in (tmp_path / "inbox").rglob("*.json"))
    assert nombres == ["correcciones_20261122_01.json", "estaciones_20261120.json",
                       "estaciones_20261121_reenvio.json", "estaciones_20261123.json"]
    # la copia exacta es identica byte a byte; el reenvio no
    orig20 = (landing / "fecha=2026-11-20" / "estaciones_20261120.json").read_bytes()
    assert (tmp_path / "inbox" / "fecha=2026-11-20" / "estaciones_20261120.json").read_bytes() == orig20
    orig21 = landing / "fecha=2026-11-21" / "estaciones_20261121.json"
    reenvio = tmp_path / "inbox" / "fecha=2026-11-21" / "estaciones_20261121_reenvio.json"
    assert reenvio.read_bytes() != orig21.read_bytes()
    assert json.loads(reenvio.read_text("utf-8")) == json.loads(orig21.read_text("utf-8"))


def test_carga3_truncada(landing, tmp_path):
    exp = inject_faults.carga3(landing, tmp_path, date(2026, 11, 24), 50)
    doc = json.loads((tmp_path / "inbox" / "fecha=2026-11-24" / "estaciones_20261124.json").read_text("utf-8"))
    assert len(doc["ListaEESSPrecio"]) == 50 and exp["bloqueante"] is True
