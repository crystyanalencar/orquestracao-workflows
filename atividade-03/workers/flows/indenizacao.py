"""
flows/indenizacao.py — decisão diária sobre cada apólice da carteira.

Não consulta API nem chama a coleta: lê do banco a coleta já gravada.
Duas formas de escolher qual coleta usar:
  coleta_flow_run_id  id da run de coleta; usa exatamente as linhas que ela
                      gravou. É o que a Automation passa quando a coleta
                      termina Completed.
  data_ref            data de referência; usa a coleta gravada para o dia.
                      Para reprocessar um dia à mão.
Sem nenhum dos dois, vale a coleta de hoje em São Paulo.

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


def _texto_informado(nome: str, valor: str) -> str:
    """Valor de parâmetro sem espaços; erro se vier vazio ou "None".

    Parâmetro preenchido por template que renderizou sem valor chega como
    texto vazio ou "None": melhor falhar do que decidir algo que ninguém pediu.
    """
    texto = valor.strip()
    if texto in ("", "None"):
        raise ValueError(f"{nome} sem valor: {valor!r}")
    return texto


def resolver_data(data_ref: str | None) -> date:
    """Aceita data (2026-12-10) ou data e hora ISO.

    Data e hora são convertidas para o fuso de São Paulo antes de virar data,
    igual à coleta: 22:00 em São Paulo é 01:00 do dia seguinte em UTC. Data e
    hora sem fuso são lidas como horário de São Paulo.
    Sem valor, vale hoje em São Paulo.
    """
    if data_ref is None:
        return datetime.now(FUSO).date()
    texto = _texto_informado("data_ref", data_ref)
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


# Em banco novo a tabela ainda não existe: criar antes de ler faz a ausência
# de coleta virar "sem coleta", não erro de tabela inexistente.

@task(retries=2, retry_delay_seconds=5)
def carregar_coleta(data_ref: date) -> dict:
    banco.criar_tabelas()
    return banco.ler_coleta(data_ref)


@task(retries=2, retry_delay_seconds=5)
def carregar_coleta_da_run(coleta_flow_run_id: str) -> tuple[date | None, dict]:
    banco.criar_tabelas()
    return banco.ler_coleta_da_run(coleta_flow_run_id)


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


def obter_coleta(data_ref: str | None, coleta_flow_run_id: str | None) -> tuple[date, dict]:
    """Dia e coleta indexada por (municipio, uf), conforme o parâmetro informado."""
    if coleta_flow_run_id is not None:
        if data_ref is not None:
            raise ValueError("Informe data_ref ou coleta_flow_run_id, não os dois: "
                             "o dia sai da própria coleta")
        run_id = _texto_informado("coleta_flow_run_id", coleta_flow_run_id)
        dia, coleta = carregar_coleta_da_run(run_id)
        if not coleta:
            # A gravação substitui o dia inteiro: se outra coleta do mesmo dia
            # gravou depois, as linhas desta run não existem mais.
            raise RuntimeError(f"Coleta {run_id} sem linhas gravadas: "
                               "falhou ou foi substituída por outra coleta do mesmo dia")
        return dia, coleta

    dia = resolver_data(data_ref)
    coleta = carregar_coleta(dia)
    if not coleta:
        raise RuntimeError(f"Sem coleta gravada para {dia}: nada a decidir")
    return dia, coleta


@flow(name="indenizacao")
def indenizacao(data_ref: str | None = None, coleta_flow_run_id: str | None = None) -> dict:
    logger = get_run_logger()
    dia, coleta = obter_coleta(data_ref, coleta_flow_run_id)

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
