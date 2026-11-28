"""Gravacao idempotente no banco marketplace.

Cada funcao recebe uma conexao psycopg2 e roda numa unica transacao. As linhas
sao ordenadas por id antes de gravar: execucoes simultaneas travam as linhas
sempre na mesma ordem, o que evita deadlock.
"""
from psycopg2.extras import execute_values

_COLUNAS_USUARIOS = ["id", "email", "username", "nome", "sobrenome", "telefone",
                     "cidade", "rua", "numero", "cep", "latitude", "longitude", "coletado_em"]
_COLUNAS_PRODUTOS = ["id", "titulo", "preco", "descricao", "categoria",
                     "imagem_url", "nota", "avaliacoes", "coletado_em"]
_COLUNAS_CARRINHOS = ["id", "usuario_id", "data", "coletado_em"]


def _upsert(cur, tabela, colunas, linhas):
    """Upsert em lote, por id. A lista ja deve vir ordenada."""
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in colunas if c != "id")
    sql = (f"INSERT INTO {tabela} ({', '.join(colunas)}) VALUES %s "
           f"ON CONFLICT (id) DO UPDATE SET {sets}")
    execute_values(cur, sql, [tuple(l[c] for c in colunas) for l in linhas])


def _gravar_simples(conn, tabela, colunas, linhas):
    linhas = sorted(linhas, key=lambda l: l["id"])
    if not linhas:
        return 0
    with conn, conn.cursor() as cur:
        _upsert(cur, tabela, colunas, linhas)
    return len(linhas)


def gravar_usuarios(conn, linhas: list[dict]) -> int:
    return _gravar_simples(conn, "usuarios", _COLUNAS_USUARIOS, linhas)


def gravar_produtos(conn, linhas: list[dict]) -> int:
    return _gravar_simples(conn, "produtos", _COLUNAS_PRODUTOS, linhas)


def gravar_carrinhos(conn, carrinhos: list[dict], itens: list[dict]) -> int:
    carrinhos = sorted(carrinhos, key=lambda c: c["id"])
    itens = sorted(itens, key=lambda i: (i["carrinho_id"], i["produto_id"]))
    if not carrinhos:
        return 0
    with conn, conn.cursor() as cur:
        _upsert(cur, "carrinhos", _COLUNAS_CARRINHOS, carrinhos)
        if itens:
            execute_values(
                cur,
                "INSERT INTO carrinho_itens (carrinho_id, produto_id, quantidade) VALUES %s "
                "ON CONFLICT (carrinho_id, produto_id) DO UPDATE SET quantidade = EXCLUDED.quantidade",
                [(i["carrinho_id"], i["produto_id"], i["quantidade"]) for i in itens],
            )
        # remove itens que sairam da API (nunca delete-then-insert: PK duplicada em corrida)
        mantidos = {c["id"]: [] for c in carrinhos}
        for i in itens:
            mantidos[i["carrinho_id"]].append(i["produto_id"])
        for cid, pids in mantidos.items():
            cur.execute(
                "DELETE FROM carrinho_itens WHERE carrinho_id = %s AND NOT (produto_id = ANY(%s))",
                (cid, pids),
            )
    return len(carrinhos)
