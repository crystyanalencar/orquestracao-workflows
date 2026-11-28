"""Fixtures compartilhadas: conexao com o banco marketplace real e dados de exemplo."""
import json
import os
from pathlib import Path

import psycopg2
import pytest

DADOS = Path(__file__).parent / "dados"


def carregar(nome):
    return json.loads((DADOS / nome).read_text(encoding="utf-8"))


@pytest.fixture
def conn():
    c = psycopg2.connect(os.environ["AIRFLOW_CONN_MARKETPLACE_DADOS"])
    yield c
    c.close()


@pytest.fixture
def limpeza():
    """Apaga tudo com id >= 9000 antes e depois do teste."""
    def apagar():
        c = psycopg2.connect(os.environ["AIRFLOW_CONN_MARKETPLACE_DADOS"])
        with c, c.cursor() as cur:
            cur.execute("DELETE FROM carrinho_itens WHERE carrinho_id >= 9000")
            cur.execute("DELETE FROM carrinhos WHERE id >= 9000")
            cur.execute("DELETE FROM produtos WHERE id >= 9000")
            cur.execute("DELETE FROM usuarios WHERE id >= 9000")
        c.close()
    apagar()
    yield
    apagar()
