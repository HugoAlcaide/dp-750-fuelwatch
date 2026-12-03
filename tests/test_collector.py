"""Colector con requests mockeado: sin red."""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from unittest import mock

import collector
import pytest
import requests

OK = json.dumps({"Fecha": "22/11/2026 0:00:00", "ListaEESSPrecio": [{"IDEESS": "1"}], "ResultadoConsulta": "OK"},
                ensure_ascii=False).encode("utf-8")


def _resp(contenido: bytes, status: int = 200) -> mock.Mock:
    r = mock.Mock(content=contenido, status_code=status)
    r.raise_for_status.side_effect = None if status < 400 else requests.HTTPError(str(status))
    return r


def test_url_y_ruta():
    d = date(2026, 11, 22)
    assert collector.url_historico("https://x", d) == "https://x/EstacionesTerrestresHist/22-11-2026"
    assert collector.ruta_destino(Path("data/landing"), d).as_posix() == \
        "data/landing/fecha=2026-11-22/estaciones_20261122.json"


def test_validar():
    assert collector.validar(b"\xef\xbb\xbf" + OK) == 1  # BOM utf-8-sig
    for malo in (b"<html>", json.dumps({"ResultadoConsulta": "KO"}).encode(),
                 json.dumps({"ResultadoConsulta": "OK", "ListaEESSPrecio": []}).encode()):
        with pytest.raises(collector.ErrorDescarga):
            collector.validar(malo)


def test_reintenta_y_cambia_a_url_alternativa():
    s = mock.Mock()
    s.get.side_effect = [requests.ConnectionError("x")] * 4 + [_resp(OK)]
    esperas: list[int] = []
    contenido, n = collector.descargar_dia(date(2026, 11, 22), s, dormir=esperas.append)
    assert contenido == OK and n == 1
    assert esperas == [2, 4, 8]
    assert collector.BASES[1] in s.get.call_args_list[-1].args[0]


def test_falla_si_todo_falla():
    s = mock.Mock()
    s.get.return_value = _resp(b"", 500)
    with pytest.raises(collector.ErrorDescarga):
        collector.descargar_dia(date(2026, 11, 22), s, dormir=lambda _: None)
    assert s.get.call_count == 8


def test_main_guarda_bytes_tal_cual_y_no_sobrescribe(tmp_path: Path):
    with mock.patch.object(collector, "descargar_dia", return_value=(OK, 1)) as m, \
            mock.patch.object(collector.time, "sleep"):
        assert collector.main(["--desde", "2026-11-21", "--hasta", "2026-11-22", "--salida", str(tmp_path)]) == 0
        assert m.call_count == 2
        assert (tmp_path / "fecha=2026-11-22" / "estaciones_20261122.json").read_bytes() == OK
        collector.main(["--desde", "2026-11-22", "--salida", str(tmp_path)])
        assert m.call_count == 2
