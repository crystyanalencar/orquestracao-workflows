from datetime import datetime, timezone
from decimal import Decimal

from conftest import carregar
from marketplace import transformar

AGORA = datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_usuario_sem_senha():
    u = carregar("usuario_1.json")
    linha = transformar.usuario_para_linha(u, AGORA)
    assert "password" not in linha
    assert u["password"] not in linha.values()


def test_usuario_achatado():
    linha = transformar.usuario_para_linha(carregar("usuario_1.json"), AGORA)
    assert linha["nome"] == "john"
    assert linha["cidade"] == "kilcoole"
    assert linha["latitude"] == -37.3159
    assert linha["coletado_em"] == AGORA


def test_produto_preco_duas_casas():
    base = {"id": 1, "title": "t", "description": "d", "category": "c",
            "image": "i", "rating": {"rate": 3.9, "count": 120}}
    assert transformar.produto_para_linha({**base, "price": 109.95}, AGORA)["preco"] == Decimal("109.95")
    p = transformar.produto_para_linha({**base, "price": 10}, AGORA)["preco"]
    assert p == Decimal("10.00") and str(p) == "10.00"


def test_carrinho_itens():
    carrinho, itens = transformar.carrinho_para_linhas(carregar("carrinho_1.json"), AGORA)
    assert carrinho["usuario_id"] == 1
    assert carrinho["data"] == datetime(2020, 3, 2, tzinfo=timezone.utc)
    assert [(i["carrinho_id"], i["produto_id"], i["quantidade"]) for i in itens] == [(1, 1, 4), (1, 2, 1), (1, 3, 6)]


def test_carrinho_produto_repetido_soma():
    c = {"id": 7, "userId": 1, "date": "2020-03-02T00:00:00.000Z",
         "products": [{"productId": 5, "quantity": 2}, {"productId": 5, "quantity": 3}]}
    _, itens = transformar.carrinho_para_linhas(c, AGORA)
    assert itens == [{"carrinho_id": 7, "produto_id": 5, "quantidade": 5}]
