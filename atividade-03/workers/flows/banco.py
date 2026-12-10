"""
flows/banco.py — acesso ao banco calango, onde fica o resultado de cada dia.

Compartilhado pelos flows de coleta e de indenização. A URL de conexão vem do
Secret Block calango-db-url: nenhum worker precisa de configuração local.

Gravar um dia substitui o resultado inteiro daquela data numa transação, então
o banco guarda sempre a última execução completa de cada dia. flow_run_id liga
cada linha à run do Prefect que a gravou (auditoria: linha -> run -> log).
"""
from datetime import date

import psycopg
from prefect.blocks.system import Secret

NOME_SECRET_DB = "calango-db-url"

DDL = """
CREATE TABLE IF NOT EXISTS coleta_municipio (
    data_ref         date         NOT NULL,
    municipio        text         NOT NULL,
    uf               text         NOT NULL,
    status           text         NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
    chuva_30d_mm     numeric(7,1),
    previsao_7d_mm   numeric(7,1),
    dias_sem_dado    integer,
    temp_open_meteo  numeric(4,1),
    temp_owm         numeric(4,1),
    erro             text,
    flow_run_id      uuid         NOT NULL,
    gravado_em       timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (data_ref, municipio, uf)
);

CREATE TABLE IF NOT EXISTS decisao_apolice (
    data_ref           date          NOT NULL,
    apolice            text          NOT NULL,
    municipio          text          NOT NULL,
    uf                 text          NOT NULL,
    decisao            text          NOT NULL
        CHECK (decisao IN ('indenizacao', 'alerta', 'conferencia', 'sem_gatilho')),
    chuva_30d_mm       numeric(7,1),
    previsao_7d_mm     numeric(7,1),
    limite_chuva_mm    numeric(7,1)  NOT NULL,
    valor_indenizacao  numeric(12,2),
    motivo             text,
    flow_run_id        uuid          NOT NULL,
    gravado_em         timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (data_ref, apolice)
);
"""

COLUNAS_COLETA = [
    "municipio", "uf", "status", "chuva_30d_mm", "previsao_7d_mm",
    "dias_sem_dado", "temp_open_meteo", "temp_owm", "erro",
]


def conectar() -> psycopg.Connection:
    return psycopg.connect(Secret.load(NOME_SECRET_DB).get())


def criar_tabelas() -> None:
    """Idempotente: cria só o que ainda não existe."""
    with conectar() as conn:
        conn.execute(DDL)


def gravar_coleta(data_ref: date, flow_run_id: str, linhas: list[dict]) -> None:
    """Substitui a coleta de data_ref pelas linhas dadas (uma por município)."""
    colunas = ["data_ref", "flow_run_id", *COLUNAS_COLETA]
    sql = (
        f"INSERT INTO coleta_municipio ({', '.join(colunas)}) "
        f"VALUES ({', '.join(f'%({c})s' for c in colunas)})"
    )
    registros = [
        {"data_ref": data_ref, "flow_run_id": flow_run_id,
         **{c: linha.get(c) for c in COLUNAS_COLETA}}
        for linha in linhas
    ]
    # "with conectar()" faz commit ao sair sem erro e rollback se algo falhar:
    # o DELETE e os INSERTs entram juntos ou não entram.
    with conectar() as conn:
        conn.execute("DELETE FROM coleta_municipio WHERE data_ref = %s", (data_ref,))
        with conn.cursor() as cur:
            cur.executemany(sql, registros)
