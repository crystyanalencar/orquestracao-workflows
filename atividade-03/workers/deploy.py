"""
deploy.py — registra os deployments, a Automation que liga coleta e indenização
e o limite de taxa do OpenWeatherMap.

Roda dentro da imagem dos workers, para o caminho do código registrado
(/opt/prefect) ser o mesmo que os workers enxergam ao executar:

    docker compose run --rm worker python deploy.py

Idempotente: o limite é criado, atualizado ou reativado pelo nome, deployments
são atualizados pelo nome, e a Automation é recriada (a nova antes de apagar a
antiga), então rodar de novo não duplica nada.

  limite owm-api                 5 vagas, 0,8 vaga devolvida por segundo, ativo
  coleta-clima/coleta-diaria     todo dia às 06:00 em America/Sao_Paulo
  indenizacao/indenizacao        sem agenda; disparada pela Automation
  Automation dispara-indenizacao coleta-diaria terminou Completed ->
                                 roda indenizacao com o id da run da coleta
"""
import sys
from pathlib import Path

from prefect import flow
from prefect.automations import (
    Automation,
    EventTrigger,
    Posture,
    ResourceSpecification,
    RunDeployment,
)
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import GlobalConcurrencyLimitUpdate
from prefect.schedules import Cron

WORK_POOL = "calango-agro"
FUSO = "America/Sao_Paulo"
NOME_AUTOMATION = "dispara-indenizacao"
ORIGEM = str(Path(__file__).resolve().parent)    # /opt/prefect dentro da imagem

# Limite de taxa das chamadas ao OpenWeatherMap (plano gratuito: 60 por minuto).
# Cada chamada ocupa uma vaga e as vagas voltam a DECAIMENTO_OWM por segundo:
# no primeiro minuto passam no máximo 5 + 0,8 × 60 = 53 chamadas, depois 48 por
# minuto. O nome é o que flows/coleta.py usa em rate_limit().
NOME_LIMITE_OWM = "owm-api"
VAGAS_OWM = 5
DECAIMENTO_OWM = 0.8

# Pool do tipo process de propósito: o worker roda num container cuja imagem
# já traz o código. ignore_warnings silencia a sugestão de usar .serve.
OPCOES = dict(work_pool_name=WORK_POOL, tags=["calango-agro"],
              print_next_steps=False, ignore_warnings=True)


def criar_limite_owm() -> None:
    """Cria o limite, corrige vagas e taxa, e reativa se estiver desligado."""
    with get_client(sync_client=True) as client:
        client.upsert_global_concurrency_limit_by_name(
            name=NOME_LIMITE_OWM,
            limit=VAGAS_OWM,
            slot_decay_per_second=DECAIMENTO_OWM,
        )
        # O upsert compara só limit e slot_decay_per_second: um limite
        # desligado pela UI continuaria desligado, e a coleta recusa rodar
        # com ele inativo (exigir_limite_ativo).
        limite = client.read_global_concurrency_limit_by_name(NOME_LIMITE_OWM)
        if not limite.active:
            client.update_global_concurrency_limit(
                NOME_LIMITE_OWM, GlobalConcurrencyLimitUpdate(active=True),
            )


def registrar_deployments():
    coleta_id = flow.from_source(
        source=ORIGEM, entrypoint="flows/coleta.py:coleta",
    ).deploy(
        name="coleta-diaria",
        schedules=[Cron("0 6 * * *", timezone=FUSO)],
        **OPCOES,
    )
    indenizacao_id = flow.from_source(
        source=ORIGEM, entrypoint="flows/indenizacao.py:indenizacao",
    ).deploy(
        name="indenizacao",
        **OPCOES,
    )
    return coleta_id, indenizacao_id


def recriar_automation(coleta_id, indenizacao_id) -> None:
    """Cria a nova antes de apagar as antigas: se a criação falhar, a anterior
    continua disparando."""
    nova = Automation(
        name=NOME_AUTOMATION,
        description="Coleta concluída com sucesso dispara a indenização "
                    "sobre as linhas que essa coleta gravou.",
        trigger=EventTrigger(
            # Só Completed dispara: coleta Failed (falhas acima do limite,
            # chave inválida) não gera indenização.
            expect={"prefect.flow-run.Completed"},
            # Só runs do deployment da coleta: execuções avulsas do flow
            # (python flows/coleta.py) não disparam nada.
            match_related=ResourceSpecification(
                {"prefect.resource.id": f"prefect.deployment.{coleta_id}"}
            ),
            posture=Posture.Reactive,
            threshold=1,
        ),
        actions=[
            RunDeployment(
                source="selected",
                deployment_id=indenizacao_id,
                # Entre os flows trafega o id da run da coleta, não uma data.
                # Cada linha de coleta_municipio guarda o flow_run_id que a
                # gravou, então a indenização lê exatamente o que essa coleta
                # gravou: sem recalcular o dia a partir de um horário (coleta
                # que termina depois da meia-noite, retry em outro dia) e sem
                # pegar a gravação de outra coleta do mesmo dia.
                parameters={
                    "coleta_flow_run_id": {
                        "__prefect_kind": "jinja",
                        "template": "{{ flow_run.id }}",
                    },
                },
            )
        ],
    ).create()

    with get_client(sync_client=True) as client:
        for existente in client.read_automations_by_name(name=NOME_AUTOMATION):
            if existente.id != nova.id:
                client.delete_automation(existente.id)


if __name__ == "__main__":
    # O caminho registrado é onde o worker procura o código. Fora da imagem ele
    # seria um caminho do host, e a falha só apareceria na primeira execução.
    if ORIGEM != "/opt/prefect":
        sys.exit(f"Rode dentro da imagem: docker compose run --rm worker python deploy.py "
                 f"(caminho atual: {ORIGEM})")
    # Antes dos deployments: a coleta exige o limite (strict=True), então não
    # pode existir agenda sem ele.
    criar_limite_owm()
    coleta_id, indenizacao_id = registrar_deployments()
    recriar_automation(coleta_id, indenizacao_id)
    print(f"Limite {NOME_LIMITE_OWM}: {VAGAS_OWM} vagas, {DECAIMENTO_OWM} por segundo, ativo.")
    print(f"Deployments no pool {WORK_POOL}: coleta-clima/coleta-diaria "
          f"(06:00 {FUSO}) e indenizacao/indenizacao (sem agenda).")
    print(f"Automation {NOME_AUTOMATION}: coleta Completed -> indenizacao "
          f"(coleta_flow_run_id).")
