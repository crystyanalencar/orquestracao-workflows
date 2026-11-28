"""DAG marketplace_captura: captura usuarios, produtos e carrinhos da FakeStore API.

As tres capturas rodam em paralelo (sem dependencia entre si); o `resumo` espera
as tres e loga uma tabela entidade x registros x worker. O retorno de cada
captura e pequeno (vai para o XCom): so metadados, nunca os dados capturados.
"""
import logging
import socket
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.providers.postgres.hooks.postgres import PostgresHook

from marketplace import api, banco, transformar

# O enunciado pede pendulum; zoneinfo (stdlib) foi escolha deliberada. O Airflow
# 2.10 converte para o mesmo efeito: timezone America/Sao_Paulo, start_date, catchup=False.
# Detalhes em docs/decisoes.md.
FUSO = ZoneInfo("America/Sao_Paulo")

log = logging.getLogger(__name__)


def _capturar(entidade, recurso, atraso, converter_e_gravar):
    """Fluxo comum: buscar, atraso opcional, transformar e gravar, devolvendo metadados."""
    inicio = datetime.now(FUSO)
    brutos = api.buscar(recurso)
    time.sleep(atraso)
    # um unico instante por execucao da task, com fuso
    coletado_em = datetime.now(FUSO)
    conn = PostgresHook(postgres_conn_id="marketplace_dados").get_conn()
    try:
        registros = converter_e_gravar(conn, brutos, coletado_em)
    finally:
        conn.close()
    return {
        "entidade": entidade,
        "registros": registros,
        "worker": socket.gethostname(),
        "inicio": inicio.isoformat(),
        "fim": datetime.now(FUSO).isoformat(),
    }


@dag(
    dag_id="marketplace_captura",
    schedule="0 6 * * *",
    start_date=datetime(2026, 11, 1, tzinfo=FUSO),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": True,
    },
    params={"atraso_segundos": Param(0, type="integer", minimum=0, maximum=300)},
    tags=["atividade-02", "marketplace"],
)
def marketplace_captura():
    @task
    def capturar_usuarios(params=None):
        def gravar(conn, brutos, coletado_em):
            linhas = [transformar.usuario_para_linha(u, coletado_em) for u in brutos]
            return banco.gravar_usuarios(conn, linhas)

        return _capturar("usuarios", "users", params["atraso_segundos"], gravar)

    @task
    def capturar_produtos(params=None):
        def gravar(conn, brutos, coletado_em):
            linhas = [transformar.produto_para_linha(p, coletado_em) for p in brutos]
            return banco.gravar_produtos(conn, linhas)

        return _capturar("produtos", "products", params["atraso_segundos"], gravar)

    @task
    def capturar_carrinhos(params=None):
        def gravar(conn, brutos, coletado_em):
            carrinhos, itens = [], []
            for c in brutos:
                cab, its = transformar.carrinho_para_linhas(c, coletado_em)
                carrinhos.append(cab)
                itens.extend(its)
            return banco.gravar_carrinhos(conn, carrinhos, itens)

        return _capturar("carrinhos", "carts", params["atraso_segundos"], gravar)

    @task
    def resumo(resultados):
        linhas = [f"{'entidade':<10} | {'registros':>9} | worker"]
        for r in resultados:
            linhas.append(f"{r['entidade']:<10} | {r['registros']:>9} | {r['worker']}")
        log.info("Resumo da captura:\n%s", "\n".join(linhas))
        return resultados

    resumo([capturar_usuarios(), capturar_produtos(), capturar_carrinhos()])


marketplace_captura()
