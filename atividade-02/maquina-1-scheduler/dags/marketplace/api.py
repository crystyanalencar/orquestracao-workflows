"""Captura de dados da FakeStore API."""
import requests

RECURSOS = {"users", "products", "carts"}
BASE_URL = "https://fakestoreapi.com"


def buscar(recurso: str, timeout: float = 30.0) -> list[dict]:
    """Busca a lista completa de um recurso. Levanta HTTPError em status >= 400."""
    if recurso not in RECURSOS:
        raise ValueError(f"recurso invalido: {recurso!r} (validos: {sorted(RECURSOS)})")
    resposta = requests.get(f"{BASE_URL}/{recurso}", timeout=timeout)
    resposta.raise_for_status()
    return resposta.json()
