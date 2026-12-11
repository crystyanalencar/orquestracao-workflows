"""
flows/indenizacao.py — decisão diária sobre cada apólice da carteira.

Não consulta API nem chama a coleta: recebe só a data de referência e lê do
banco a coleta gravada para ela. Disparado por Automation quando a coleta
termina Completed; também roda à mão para reprocessar um dia.

Decisão por apólice, nesta ordem:
  conferencia   município suspeito, com falha ou sem coleta: não gera
                indenização nem alerta, vai para conferência manual
  indenizacao   chuva_30d < limite: paga valor_segurado × fator
  alerta        limite ≤ chuva_30d ≤ 1,2 × limite e previsão 7 dias < 5 mm
  sem_gatilho   demais casos
"""
import csv
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run

import banco

FUSO = ZoneInfo("America/Sao_Paulo")
CARTEIRA = Path(__file__).resolve().parent.parent / "carteira.csv"

FAIXA_ALERTA = Decimal("1.2")         # até 20% acima do limite
PREVISAO_ALERTA_MM = Decimal("5")     # previsão abaixo disso mantém o alerta
CENTAVOS = Decimal("0.01")


def resolver_data(data_ref: str | None) -> date:
    """Aceita data (2026-12-10) ou data e hora ISO, vinda da Automation.

    Data e hora são convertidas para o fuso de São Paulo antes de virar data,
    igual à coleta: uma coleta às 22:00 em São Paulo é 01:00 do dia seguinte
    em UTC. Data e hora sem fuso são lidas como horário de São Paulo.
    Sem valor, vale hoje em São Paulo (execução manual).
    """
    if data_ref is None:
        return datetime.now(FUSO).date()
    texto = data_ref.strip()
    if texto in ("", "None"):
        # Template da Automation renderizado sem valor: melhor falhar do que
        # decidir um dia que ninguém pediu.
        raise ValueError(f"data_ref sem valor: {data_ref!r}")
    if len(texto) == 10:
        return date.fromisoformat(texto)
    instante = datetime.fromisoformat(texto)
    if instante.tzinfo is None:
        instante = instante.replace(tzinfo=FUSO)
    return instante.astimezone(FUSO).date()


def ler_apolices() -> list[dict]:
    with CARTEIRA.open(encoding="utf-8") as f:
        apolices = [
            {**linha,
             "limite_chuva_mm": Decimal(linha["limite_chuva_mm"]),
             "valor_segurado": Decimal(linha["valor_segurado"]),
             "fator": Decimal(linha["fator"])}
            for linha in csv.DictReader(f)
        ]
    # Apólice repetida violaria a chave de decisao_apolice só na gravação,
    # depois de todo o cálculo: falhar aqui deixa o motivo claro.
    vistas = set()
    for a in apolices:
        if a["apolice"] in vistas:
            raise ValueError(f"Carteira inconsistente: apólice {a['apolice']} repetida")
        vistas.add(a["apolice"])
    return apolices


@task(retries=2, retry_delay_seconds=5)
def carregar_coleta(data_ref: date) -> dict:
    # Em banco novo a tabela ainda não existe: criar antes de ler faz a
    # ausência de coleta virar "sem coleta", não erro de tabela inexistente.
    banco.criar_tabelas()
    return banco.ler_coleta(data_ref)


def decidir(apolice: dict, municipio: dict | None) -> dict:
    limite = apolice["limite_chuva_mm"]
    decisao = {
        "apolice": apolice["apolice"],
        "municipio": apolice["municipio"],
        "uf": apolice["uf"],
        "limite_chuva_mm": limite,
        "chuva_30d_mm": municipio and municipio["chuva_30d_mm"],
        "previsao_7d_mm": municipio and municipio["previsao_7d_mm"],
        "coleta_flow_run_id": municipio and municipio["flow_run_id"],
        "valor_indenizacao": None,
    }
    if municipio is None:
        return {**decisao, "decisao": "conferencia", "motivo": "município sem coleta no dia"}
    if municipio["status"] != "ok":
        return {**decisao, "decisao": "conferencia",
                "motivo": f"município {municipio['status']} na coleta"}

    chuva, previsao = municipio["chuva_30d_mm"], municipio["previsao_7d_mm"]
    if chuva < limite:
        valor = (apolice["valor_segurado"] * apolice["fator"]).quantize(CENTAVOS)
        return {**decisao, "decisao": "indenizacao", "valor_indenizacao": valor,
                "motivo": f"chuva {chuva} mm < limite {limite} mm"}
    if chuva <= limite * FAIXA_ALERTA and previsao < PREVISAO_ALERTA_MM:
        return {**decisao, "decisao": "alerta",
                "motivo": f"chuva {chuva} mm entre o limite {limite} mm e "
                          f"{limite * FAIXA_ALERTA} mm, previsão {previsao} mm < "
                          f"{PREVISAO_ALERTA_MM} mm"}
    return {**decisao, "decisao": "sem_gatilho", "motivo": None}


@task(retries=2, retry_delay_seconds=5)
def gravar(data_ref: date, decisoes: list[dict]) -> None:
    banco.gravar_decisoes(data_ref, flow_run.id, decisoes)


@flow(name="indenizacao")
def indenizacao(data_ref: str | None = None) -> dict:
    logger = get_run_logger()
    dia = resolver_data(data_ref)
    coleta = carregar_coleta(dia)
    if not coleta:
        raise RuntimeError(f"Sem coleta gravada para {dia}: nada a decidir")

    decisoes = [decidir(a, coleta.get((a["municipio"], a["uf"])))
                for a in ler_apolices()]
    por_tipo = {t: [d for d in decisoes if d["decisao"] == t]
                for t in ("indenizacao", "alerta", "conferencia", "sem_gatilho")}

    for d in por_tipo["indenizacao"]:
        logger.info("Indenização: %s (%s/%s) R$ %s: %s",
                    d["apolice"], d["municipio"], d["uf"], d["valor_indenizacao"], d["motivo"])
    for d in por_tipo["alerta"]:
        logger.warning("Alerta: %s (%s/%s): %s",
                       d["apolice"], d["municipio"], d["uf"], d["motivo"])
    for d in por_tipo["conferencia"]:
        logger.warning("Conferência manual: %s (%s/%s): %s",
                       d["apolice"], d["municipio"], d["uf"], d["motivo"])

    total = sum((d["valor_indenizacao"] for d in por_tipo["indenizacao"]), Decimal("0"))
    logger.info("Decisões de %s: %d indenizações (R$ %s), %d alertas, "
                "%d em conferência, %d sem gatilho",
                dia, len(por_tipo["indenizacao"]), total, len(por_tipo["alerta"]),
                len(por_tipo["conferencia"]), len(por_tipo["sem_gatilho"]))

    gravar(dia, decisoes)
    return {"data_ref": dia.isoformat(), "total_indenizado": str(total),
            **{t: len(v) for t, v in por_tipo.items()}}


if __name__ == "__main__":
    indenizacao()
