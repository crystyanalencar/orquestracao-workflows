"""Transformacoes puras: JSON da API -> linhas das tabelas (sem I/O)."""
from datetime import datetime, timezone
from decimal import Decimal


def usuario_para_linha(u: dict, coletado_em: datetime) -> dict:
    """Achata o usuario. A senha da API nunca e copiada."""
    endereco = u.get("address", {})
    geo = endereco.get("geolocation", {})
    return {
        "id": u["id"],
        "email": u.get("email"),
        "username": u.get("username"),
        "nome": u.get("name", {}).get("firstname"),
        "sobrenome": u.get("name", {}).get("lastname"),
        "telefone": u.get("phone"),
        "cidade": endereco.get("city"),
        "rua": endereco.get("street"),
        "numero": endereco.get("number"),
        "cep": endereco.get("zipcode"),
        "latitude": float(geo["lat"]) if geo.get("lat") is not None else None,
        "longitude": float(geo["long"]) if geo.get("long") is not None else None,
        "coletado_em": coletado_em,
    }


def produto_para_linha(p: dict, coletado_em: datetime) -> dict:
    rating = p.get("rating", {})
    return {
        "id": p["id"],
        "titulo": p.get("title"),
        # str() evita artefatos de float; quantize fixa 2 casas
        "preco": Decimal(str(p["price"])).quantize(Decimal("0.01")),
        "descricao": p.get("description"),
        "categoria": p.get("category"),
        "imagem_url": p.get("image"),
        "nota": rating.get("rate"),
        "avaliacoes": rating.get("count"),
        "coletado_em": coletado_em,
    }


def carrinho_para_linhas(c: dict, coletado_em: datetime) -> tuple[dict, list[dict]]:
    """Devolve (carrinho, itens). Produto repetido no carrinho soma a quantidade."""
    data = datetime.fromisoformat(c["date"].replace("Z", "+00:00"))
    if data.tzinfo is None:
        data = data.replace(tzinfo=timezone.utc)
    quantidades: dict[int, int] = {}
    for item in c.get("products", []):
        pid = item["productId"]
        quantidades[pid] = quantidades.get(pid, 0) + item["quantity"]
    carrinho = {"id": c["id"], "usuario_id": c["userId"], "data": data, "coletado_em": coletado_em}
    itens = [{"carrinho_id": c["id"], "produto_id": pid, "quantidade": q}
             for pid, q in quantidades.items()]
    return carrinho, itens
