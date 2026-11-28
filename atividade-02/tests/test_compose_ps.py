"""Leitura da saída do `docker compose ps --format json` (funções puras do adaptador)."""
from autoscaler import itens_compose_ps, parados


def test_array_json():
    assert itens_compose_ps('[{"Name": "a"}, {"Name": "b"}]') == [{"Name": "a"}, {"Name": "b"}]


def test_um_objeto_por_linha():
    assert itens_compose_ps('{"Name": "a"}\n\n{"Name": "b"}\n') == [{"Name": "a"}, {"Name": "b"}]


def test_saida_vazia():
    assert itens_compose_ps("") == []
    assert itens_compose_ps("  \n") == []


def test_parados_so_do_servico_e_nao_rodando():
    itens = [
        {"Name": "w-3", "Service": "airflow-worker", "State": "exited"},
        {"Name": "w-1", "Service": "airflow-worker", "State": "running"},
        {"Name": "w-2", "Service": "airflow-worker", "State": "created"},
        {"Name": "w-4", "Service": "airflow-worker", "State": "dead"},
        {"Name": "w-5", "Service": "airflow-worker", "State": "restarting"},
        {"Name": "x-1", "Service": "outro", "State": "exited"},
    ]
    assert parados(itens, "airflow-worker") == ["w-2", "w-3", "w-4"]
