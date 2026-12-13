"""
flows/banco.py — acesso ao banco calango, onde fica o resultado de cada dia.

Compartilhado pelos flows de coleta e de indenização. A URL de conexão vem do
Secret Block calango-db-url: nenhum worker precisa de configuração local.

Gravar um dia substitui o resultado inteiro daquela data numa transação, então
o banco guarda sempre a última execução completa de cada dia. flow_run_id liga
cada linha à run do Prefect que a gravou (auditoria: linha -> run -> log), e
coleta_flow_run_id liga cada decisão à coleta cujos dados ela usou.
"""
from datetime import date

import psycopg
from psycopg.rows import dict_row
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
    data_ref            date          NOT NULL,
    apolice             text          NOT NULL,
    municipio           text          NOT NULL,
    uf                  text          NOT NULL,
    decisao             text          NOT NULL
        CHECK (decisao IN ('indenizacao', 'alerta', 'conferencia', 'sem_gatilho')),
    chuva_30d_mm        numeric(7,1),
    previsao_7d_mm      numeric(7,1),
    limite_chuva_mm     numeric(7,1)  NOT NULL,
    valor_indenizacao   numeric(12,2),
    motivo              text,
    coleta_flow_run_id  uuid,
    flow_run_id         uuid          NOT NULL,
    gravado_em          timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (data_ref, apolice)
);
"""

COLUNAS_COLETA = [
    "municipio", "uf", "status", "chuva_30d_mm", "previsao_7d_mm",
    "dias_sem_dado", "temp_open_meteo", "temp_owm", "erro",
]

COLUNAS_DECISAO = [
    "apolice", "municipio", "uf", "decisao", "chuva_30d_mm", "previsao_7d_mm",
    "limite_chuva_mm", "valor_indenizacao", "motivo", "coleta_flow_run_id",
]

# Colunas que a indenização lê da coleta.
SELECT_COLETA = ("SELECT data_ref, municipio, uf, status, chuva_30d_mm, previsao_7d_mm, "
                 "flow_run_id FROM coleta_municipio")


def conectar() -> psycopg.Connection:
    return psycopg.connect(Secret.load(NOME_SECRET_DB).get())


def criar_tabelas() -> None:
    """Idempotente: cria só o que ainda não existe."""
    with conectar() as conn:
        conn.execute(DDL)


def _substituir_dia(tabela: str, colunas: list[str], data_ref: date,
                    flow_run_id: str, linhas: list[dict]) -> None:
    """Apaga o dia e insere as linhas novas na mesma transação."""
    todas = ["data_ref", "flow_run_id", *colunas]
    sql = (
        f"INSERT INTO {tabela} ({', '.join(todas)}) "
        f"VALUES ({', '.join(f'%({c})s' for c in todas)})"
    )
    registros = [
        {"data_ref": data_ref, "flow_run_id": flow_run_id,
         **{c: linha.get(c) for c in colunas}}
        for linha in linhas
    ]
    # "with conectar()" faz commit ao sair sem erro e rollback se algo falhar:
    # o DELETE e os INSERTs entram juntos ou não entram.
    with conectar() as conn:
        # Duas gravações do mesmo dia em paralelo: a segunda espera a primeira
        # terminar. Sem isso, o DELETE dela não vê as linhas ainda não
        # confirmadas da outra, e o INSERT colide na chave primária.
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))",
                     (f"{tabela}:{data_ref}",))
        conn.execute(f"DELETE FROM {tabela} WHERE data_ref = %s", (data_ref,))
        with conn.cursor() as cur:
            cur.executemany(sql, registros)


def gravar_coleta(data_ref: date, flow_run_id: str, linhas: list[dict]) -> None:
    """Substitui a coleta de data_ref pelas linhas dadas (uma por município)."""
    _substituir_dia("coleta_municipio", COLUNAS_COLETA, data_ref, flow_run_id, linhas)


def gravar_decisoes(data_ref: date, flow_run_id: str, linhas: list[dict]) -> None:
    """Substitui as decisões de data_ref pelas linhas dadas (uma por apólice)."""
    _substituir_dia("decisao_apolice", COLUNAS_DECISAO, data_ref, flow_run_id, linhas)


def _indexar(linhas: list[dict]) -> dict[tuple[str, str], dict]:
    return {(l["municipio"], l["uf"]): l for l in linhas}


def ler_coleta(data_ref: date) -> dict[tuple[str, str], dict]:
    """Coleta de data_ref indexada por (municipio, uf); vazio se não houver."""
    with conectar() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(f"{SELECT_COLETA} WHERE data_ref = %s", (data_ref,))
        return _indexar(cur.fetchall())


def ler_coleta_da_run(flow_run_id: str) -> tuple[date | None, dict[tuple[str, str], dict]]:
    """Data e linhas gravadas pela coleta flow_run_id, indexadas por (municipio, uf).

    (None, {}) se essa run não gravou (terminou Failed) ou se outra coleta do
    mesmo dia já substituiu a gravação dela.
    """
    with conectar() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(f"{SELECT_COLETA} WHERE flow_run_id = %s", (flow_run_id,))
        linhas = cur.fetchall()
    if not linhas:
        return None, {}
    return linhas[0]["data_ref"], _indexar(linhas)
