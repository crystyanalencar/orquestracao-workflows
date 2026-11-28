"""Testes de estrutura da DAG marketplace_captura (sem executar tasks)."""
import os

import pytest
from airflow.models import DagBag

CAPTURAS = {"capturar_usuarios", "capturar_produtos", "capturar_carrinhos"}


@pytest.fixture(scope="module")
def dagbag():
    pasta = os.path.join(os.environ.get("AIRFLOW_HOME", "/opt/airflow"), "dags")
    return DagBag(dag_folder=pasta, include_examples=False)


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.get_dag("marketplace_captura")


def test_sem_erro_de_import(dagbag):
    assert dagbag.import_errors == {}


def test_tasks(dag):
    assert {t.task_id for t in dag.tasks} == CAPTURAS | {"resumo"}


def test_capturas_paralelas(dag):
    for tid in CAPTURAS:
        assert dag.get_task(tid).upstream_task_ids == set()
    assert dag.get_task("resumo").upstream_task_ids == CAPTURAS


def test_agendamento(dag):
    assert dag.timezone.name == "America/Sao_Paulo"
    assert dag.catchup is False
    assert dag.schedule_interval == "0 6 * * *"
    assert dag.start_date is not None


def test_param_atraso(dag):
    p = dag.params.get_param("atraso_segundos")
    assert p.value == 0
    assert p.schema["minimum"] == 0
    assert p.schema["maximum"] == 300


def test_retries(dag):
    for tid in CAPTURAS:
        t = dag.get_task(tid)
        assert t.retries == 2
        assert t.retry_exponential_backoff is True
