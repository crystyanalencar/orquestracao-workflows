import os
import threading
from datetime import datetime, timezone
from decimal import Decimal

import psycopg2

from marketplace import banco

AGORA = datetime(2026, 1, 1, tzinfo=timezone.utc)


def produto(i, preco):
    return {"id": i, "titulo": f"p{i}", "preco": Decimal(preco), "descricao": "d",
            "categoria": "c", "imagem_url": "u", "nota": 4.5, "avaliacoes": 10,
            "coletado_em": AGORA}


def carrinho(i, produtos):
    c = {"id": i, "usuario_id": 1, "data": AGORA, "coletado_em": AGORA}
    itens = [{"carrinho_id": i, "produto_id": p, "quantidade": q} for p, q in produtos]
    return c, itens


def test_upsert_idempotente(conn, limpeza):
    assert banco.gravar_produtos(conn, [produto(9001, "1.00"), produto(9002, "2.00")]) == 2
    banco.gravar_produtos(conn, [produto(9002, "3.00"), produto(9001, "9.99")])
    with conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM produtos WHERE id >= 9000")
        assert cur.fetchone()[0] == 2
        cur.execute("SELECT preco FROM produtos WHERE id = 9001")
        assert cur.fetchone()[0] == Decimal("9.99")


def test_itens_regravados(conn, limpeza):
    c, itens = carrinho(9001, [(1, 1), (2, 2), (3, 3)])
    banco.gravar_carrinhos(conn, [c], itens)
    c, itens = carrinho(9001, [(1, 5), (2, 2)])
    assert banco.gravar_carrinhos(conn, [c], itens) == 1
    with conn, conn.cursor() as cur:
        cur.execute("SELECT produto_id, quantidade FROM carrinho_itens WHERE carrinho_id = 9001 ORDER BY 1")
        assert cur.fetchall() == [(1, 5), (2, 2)]


def test_gravacao_concorrente(limpeza):
    n = 5
    barreira = threading.Barrier(n)
    erros = []
    dsn = os.environ["AIRFLOW_CONN_MARKETPLACE_DADOS"]
    pares = [carrinho(9000 + i, [(1, i), (2, 2), (3, 3)]) for i in (1, 2, 3)]
    carrinhos = [p[0] for p in pares]
    itens = [it for p in pares for it in p[1]]

    def tarefa(k):
        c = psycopg2.connect(dsn)
        try:
            # ordem diferente por thread: a ordenacao interna deve evitar deadlock
            ordem = (carrinhos, itens) if k % 2 == 0 else (carrinhos[::-1], itens[::-1])
            barreira.wait()
            banco.gravar_carrinhos(c, *ordem)
        except Exception as e:  # noqa: BLE001
            erros.append(repr(e))
        finally:
            c.close()

    ts = [threading.Thread(target=tarefa, args=(k,)) for k in range(n)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert erros == []
    c = psycopg2.connect(dsn)
    with c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM carrinhos WHERE id >= 9000")
        assert cur.fetchone()[0] == 3
        cur.execute("SELECT carrinho_id, produto_id, quantidade FROM carrinho_itens WHERE carrinho_id >= 9000 ORDER BY 1,2")
        assert cur.fetchall() == [(9000 + i, p, q) for i in (1, 2, 3) for p, q in [(1, i), (2, 2), (3, 3)]]
    c.close()
