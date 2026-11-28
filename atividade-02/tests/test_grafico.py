"""O grafico do pico gera um PNG a partir do CSV do autoscaler.

Pula onde nao ha matplotlib (container de testes do Airflow); roda via scripts/grafico_pico.sh.
"""
import importlib.util
import pathlib

import pytest

pytest.importorskip("matplotlib")

CAMINHO = pathlib.Path(__file__).resolve().parent.parent / "scripts" / "grafico_pico.py"
CSV = """timestamp,queued,running,desejado,ativos,esvaziando,acao,worker
2026-11-28T12:00:00-03:00,0,0,1,1,0,manter,
2026-11-28T12:00:05-03:00,5,1,3,1,0,subir,w2
2026-11-28T12:00:10-03:00,3,3,5,3,0,manter,
2026-11-28T12:00:15-03:00,0,5,5,5,0,manter,
2026-11-28T12:00:20-03:00,0,1,1,5,2,esvaziar,w5
2026-11-28T12:00:20-03:00,0,1,1,4,1,remover,w5
2026-11-28T12:00:22-03:00,,,,,,erro,"RuntimeError: falhou, tente"
2026-11-28T12:00:25-03:00,0,0,1,1,0,manter,
"""


def test_grafico_gera_png(tmp_path):
    spec = importlib.util.spec_from_file_location("grafico_pico", CAMINHO)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    csv_path, png = tmp_path / "a.csv", tmp_path / "a.png"
    csv_path.write_text(CSV, encoding="utf-8")
    modulo.desenhar(str(csv_path), str(png))
    assert png.stat().st_size > 0
