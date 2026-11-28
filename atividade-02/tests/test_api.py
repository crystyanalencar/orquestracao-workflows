import pytest
import requests

from marketplace import api


class RespostaFalsa:
    def __init__(self, status=200, corpo=None):
        self.status_code, self._corpo = status, corpo if corpo is not None else []

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")

    def json(self):
        return self._corpo


def test_recurso_invalido_levanta():
    with pytest.raises(ValueError):
        api.buscar("orders")


def test_http_500_levanta(monkeypatch):
    monkeypatch.setattr(api.requests, "get", lambda *a, **k: RespostaFalsa(500))
    with pytest.raises(requests.HTTPError):
        api.buscar("users")


def test_timeout_repassado(monkeypatch):
    visto = {}

    def falso(url, **kw):
        visto.update(url=url, **kw)
        return RespostaFalsa(corpo=[{"id": 1}])

    monkeypatch.setattr(api.requests, "get", falso)
    assert api.buscar("products") == [{"id": 1}]
    assert visto["timeout"] == 30.0
    assert visto["url"] == "https://fakestoreapi.com/products"
