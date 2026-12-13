"""
flows/coleta.py — coleta diária do clima por município da carteira.

Para cada município (uma consulta por município, mesmo com várias apólices):
chuva acumulada nos 30 dias anteriores e prevista para 7 dias (Open-Meteo),
temperatura atual nas duas fontes (Open-Meteo e OpenWeatherMap).

Status por município:
  falha     alguma fonte falhou depois dos retries: sem as duas não há conferência
  suspeito  temperaturas diferem mais de LIMITE_DIF_TEMP_C, ou há dia sem dado
            de chuva (somar ausência como 0 mm subestima a chuva e paga indevido)
  ok        demais casos

As temperaturas são arredondadas a uma casa decimal antes da comparação: a
regra usa o mesmo valor que vai para o log e para o banco (numeric(4,1)), então
a linha gravada reproduz a decisão.

Mais de LIMITE_FALHAS dos municípios em falha indica problema geral (API fora
do ar, chave inválida): o flow termina Failed sem gravar. A falha de uma única
fonte conta como falha do município, então chave do OpenWeatherMap inválida
derruba a coleta e a indenização não dispara.

As consultas ao OpenWeatherMap passam pelo limite de taxa NOME_LIMITE_OWM
(global concurrency limit do Prefect, criado pelo deploy.py): o plano gratuito
aceita 60 chamadas por minuto, e o .map dispararia todas de uma vez.

Gravar substitui o resultado do dia: a última coleta concluída de uma data é a
que vale. A indenização disparada por uma coleta lê só as linhas gravadas por
ela (flow_run_id).
"""
import csv
import logging
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from prefect import flow, get_run_logger, task, unmapped
from prefect.blocks.system import Secret
from prefect.client.orchestration import get_client
from prefect.concurrency.sync import rate_limit
from prefect.runtime import flow_run

import banco

# O httpx registra cada requisição em INFO com a URL completa, e a do
# OpenWeatherMap leva a chave. Fixar WARNING aqui impede que a chave vá para o
# log mesmo se alguém subir o nível de log do Prefect.
for _nome in ("httpx", "httpcore"):
    logging.getLogger(_nome).setLevel(logging.WARNING)

FUSO = ZoneInfo("America/Sao_Paulo")
CARTEIRA = Path(__file__).resolve().parent.parent / "carteira.csv"

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OWM_URL = "https://api.openweathermap.org/data/2.5/weather"
NOME_SECRET_OWM = "owm-api-key"
# Limite de taxa compartilhado por todas as runs e workers. O mesmo nome é
# criado pelo deploy.py, que define a taxa.
NOME_LIMITE_OWM = "owm-api"

DIAS_PASSADOS = 30                  # chuva acumulada: 30 dias ANTERIORES a hoje
DIAS_PREVISAO = 7                   # hoje + 6 dias
LIMITE_DIF_TEMP_C = Decimal("3.0")  # acima disso, município suspeito
CASA_TEMP = Decimal("0.1")          # precisão da temperatura no log e no banco
LIMITE_FALHAS = 0.20                # acima disso, a coleta inteira falha
TIMEOUT_S = 15

# Espera crescente com variação aleatória: depois de um bloqueio por excesso de
# requisições (HTTP 429), as tasks não voltam todas no mesmo instante.
RETRIES = dict(retries=3, retry_delay_seconds=[10, 30, 60], retry_jitter_factor=0.5)


def ler_municipios() -> list[dict]:
    """Municípios únicos da carteira, na ordem em que aparecem."""
    unicos = {}
    with CARTEIRA.open(encoding="utf-8") as f:
        for linha in csv.DictReader(f):
            chave = (linha["municipio"], linha["uf"])
            coords = (float(linha["latitude"]), float(linha["longitude"]))
            if chave not in unicos:
                unicos[chave] = {"municipio": chave[0], "uf": chave[1],
                                 "latitude": coords[0], "longitude": coords[1]}
            elif (unicos[chave]["latitude"], unicos[chave]["longitude"]) != coords:
                raise ValueError(
                    f"Carteira inconsistente: {chave[0]}/{chave[1]} com coordenadas "
                    f"diferentes na apólice {linha['apolice']}"
                )
    if not unicos:
        raise ValueError(f"Carteira sem municípios: {CARTEIRA}")
    return list(unicos.values())


def exigir_limite_ativo() -> None:
    """Falha se o limite de taxa do OpenWeatherMap estiver desativado.

    rate_limit(strict=True) só pega limite inexistente: limite desativado é
    ignorado em silêncio e as chamadas sairiam todas de uma vez.
    """
    with get_client(sync_client=True) as client:
        limite = client.read_global_concurrency_limit_by_name(NOME_LIMITE_OWM)
    if not limite.active:
        raise RuntimeError(
            f"Limite de taxa {NOME_LIMITE_OWM} desativado: reative na UI "
            f"(Concurrency) ou rode o deploy.py"
        )


def arredondar_temp(valor: float) -> Decimal:
    """Uma casa decimal, metade para longe do zero, como o numeric do Postgres.

    Decimal(str(...)) parte do valor como a API o escreveu (28.05, não
    28.0499999...), então o arredondamento não depende da representação binária.
    """
    return Decimal(str(valor)).quantize(CASA_TEMP, rounding=ROUND_HALF_UP)


def _get(fonte: str, municipio: dict, url: str, params: dict) -> dict:
    """GET com erro sem URL: na URL do OpenWeatherMap vai a chave."""
    nome = f"{municipio['municipio']}/{municipio['uf']}"
    try:
        resp = httpx.get(url, params=params, timeout=TIMEOUT_S)
    except httpx.HTTPError as erro:
        # from None: o traceback não carrega a exceção original (que guarda a requisição).
        raise RuntimeError(f"{fonte} inacessível para {nome}: {type(erro).__name__}") from None
    if resp.status_code != 200:
        raise RuntimeError(f"{fonte} respondeu HTTP {resp.status_code} para {nome}")
    return resp.json()


@task(**RETRIES, task_run_name="open-meteo-{municipio[municipio]}-{municipio[uf]}")
def buscar_open_meteo(municipio: dict, data_ref: date) -> dict:
    nome = f"{municipio['municipio']}/{municipio['uf']}"
    dados = _get("Open-Meteo", municipio, OPEN_METEO_URL, {
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
        "past_days": DIAS_PASSADOS,
        "forecast_days": DIAS_PREVISAO,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "timezone": "America/Sao_Paulo",
    })
    datas = dados["daily"]["time"]
    chuva = dados["daily"]["precipitation_sum"]
    temperatura = dados["current"]["temperature_2m"]

    # O corte passado/previsão é por posição: só vale se vierem os 37 dias e o
    # dia 30 for hoje. Qualquer desvio vira falha, não chuva no período errado.
    if len(chuva) != DIAS_PASSADOS + DIAS_PREVISAO or datas[DIAS_PASSADOS] != data_ref.isoformat():
        raise RuntimeError(
            f"Open-Meteo devolveu janela inesperada para {nome}: "
            f"{len(chuva)} dias, hoje={datas[DIAS_PASSADOS] if len(datas) > DIAS_PASSADOS else '?'}"
        )
    if temperatura is None:
        raise RuntimeError(f"Open-Meteo sem temperatura atual para {nome}")

    passado, previsao = chuva[:DIAS_PASSADOS], chuva[DIAS_PASSADOS:]
    return {
        "chuva_30d_mm": round(sum(v for v in passado if v is not None), 1),
        "previsao_7d_mm": round(sum(v for v in previsao if v is not None), 1),
        "dias_sem_dado": sum(v is None for v in chuva),
        "temp_open_meteo": temperatura,
    }


@task(**RETRIES, task_run_name="owm-{municipio[municipio]}-{municipio[uf]}")
def buscar_owm(municipio: dict) -> float:
    # A chave é lida aqui dentro para nunca ser parâmetro de task (parâmetros
    # ficam registrados no Prefect).
    chave = Secret.load(NOME_SECRET_OWM).get()
    # Espera uma vaga do limite de taxa antes de cada chamada, inclusive nos
    # retries. strict=True: sem o limite criado, falha em vez de seguir sem
    # limite (o padrão só registra um aviso e dispara tudo de uma vez).
    rate_limit(NOME_LIMITE_OWM, strict=True)
    dados = _get("OpenWeatherMap", municipio, OWM_URL, {
        "lat": municipio["latitude"],
        "lon": municipio["longitude"],
        "units": "metric",
        "appid": chave,
    })
    return dados["main"]["temp"]


def consolidar(municipio: dict, futuro_om, futuro_owm) -> dict:
    """Junta as duas fontes de um município e define o status."""
    linha = {"municipio": municipio["municipio"], "uf": municipio["uf"]}
    erros = []
    try:
        linha.update(futuro_om.result())
    except Exception as erro:
        erros.append(str(erro))
    try:
        linha["temp_owm"] = futuro_owm.result()
    except Exception as erro:
        erros.append(str(erro))

    # Arredonda uma vez, antes da regra: comparar o valor bruto deixaria um
    # município suspeito com temperaturas que, gravadas, diferem exatamente
    # 3,0 °C (25.0 contra 28.04), e a subtração em float também erra a borda
    # (18.1 - 15.1 > 3.0).
    for campo in ("temp_open_meteo", "temp_owm"):
        if linha.get(campo) is not None:
            linha[campo] = arredondar_temp(linha[campo])

    if erros:
        linha["status"] = "falha"
        linha["erro"] = "; ".join(erros)
    elif (abs(linha["temp_open_meteo"] - linha["temp_owm"]) > LIMITE_DIF_TEMP_C
          or linha["dias_sem_dado"] > 0):
        linha["status"] = "suspeito"
    else:
        linha["status"] = "ok"
    return linha


@task(retries=2, retry_delay_seconds=5)
def gravar(data_ref: date, linhas: list[dict]) -> None:
    banco.criar_tabelas()
    banco.gravar_coleta(data_ref, flow_run.id, linhas)


@flow(name="coleta-clima")
def coleta() -> dict:
    logger = get_run_logger()
    # Data no fuso de São Paulo: o container roda em UTC.
    data_ref = datetime.now(FUSO).date()
    municipios = ler_municipios()
    exigir_limite_ativo()
    logger.info("Coleta de %s: %d municípios", data_ref, len(municipios))

    # .map dispara uma task por município, em paralelo, para cada fonte.
    # unmapped: a mesma data vai para todas, em vez de ser iterada.
    futuros_om = buscar_open_meteo.map(municipios, data_ref=unmapped(data_ref))
    futuros_owm = buscar_owm.map(municipios)
    linhas = [consolidar(m, om, owm)
              for m, om, owm in zip(municipios, futuros_om, futuros_owm)]

    falhas = [l for l in linhas if l["status"] == "falha"]
    suspeitos = [l for l in linhas if l["status"] == "suspeito"]
    for l in suspeitos:
        logger.warning("Suspeito: %s/%s (Open-Meteo %s °C, OWM %s °C, %d dias sem dado de chuva)",
                       l["municipio"], l["uf"], l["temp_open_meteo"], l["temp_owm"],
                       l["dias_sem_dado"])
    for l in falhas:
        logger.warning("Falha: %s/%s: %s", l["municipio"], l["uf"], l["erro"])

    proporcao = len(falhas) / len(linhas)
    logger.info("Resultado: %d ok, %d suspeitos, %d falhas (%.0f%%)",
                len(linhas) - len(suspeitos) - len(falhas),
                len(suspeitos), len(falhas), proporcao * 100)

    if proporcao > LIMITE_FALHAS:
        raise RuntimeError(
            f"{len(falhas)} de {len(linhas)} municípios falharam "
            f"({proporcao:.0%} > {LIMITE_FALHAS:.0%}): problema geral, coleta não gravada"
        )

    gravar(data_ref, linhas)
    return {"data_ref": data_ref.isoformat(), "municipios": len(linhas),
            "suspeitos": len(suspeitos), "falhas": len(falhas)}


if __name__ == "__main__":
    coleta()
