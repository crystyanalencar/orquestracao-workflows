"""
deploy.py — registra os deployments e a Automation que liga coleta e indenização.

Roda dentro da imagem dos workers, para o caminho do código registrado
(/opt/prefect) ser o mesmo que os workers enxergam ao executar:

    docker compose run --rm worker python deploy.py

Idempotente: deployments são atualizados pelo nome, e a Automation é recriada
(a nova antes de apagar a antiga), então rodar de novo não duplica nada.

  coleta-clima/coleta-diaria     todo dia às 06:00 em America/Sao_Paulo
  indenizacao/indenizacao        sem agenda; disparada pela Automation
  Automation dispara-indenizacao coleta-diaria terminou Completed ->
                                 roda indenizacao com a data da coleta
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
from prefect.schedules import Cron

WORK_POOL = "calango-agro"
FUSO = "America/Sao_Paulo"
NOME_AUTOMATION = "dispara-indenizacao"
ORIGEM = str(Path(__file__).resolve().parent)    # /opt/prefect dentro da imagem

# Pool do tipo process de propósito: o worker roda num container cuja imagem
# já traz o código. ignore_warnings silencia a sugestão de usar .serve.
OPCOES = dict(work_pool_name=WORK_POOL, tags=["calango-agro"],
              print_next_steps=False, ignore_warnings=True)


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
        description="Coleta concluída com sucesso dispara a indenização do mesmo dia.",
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
                # Entre os flows trafega só a data: o instante em que a coleta
                # terminou, que indenizacao.resolver_data converte para o dia em
                # São Paulo. Não o start_time: num retry ele guarda a data da
                # primeira tentativa, e a coleta grava a data do dia do retry.
                parameters={
                    "data_ref": {
                        "__prefect_kind": "jinja",
                        "template": "{{ flow_run.state.timestamp }}",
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
    coleta_id, indenizacao_id = registrar_deployments()
    recriar_automation(coleta_id, indenizacao_id)
    print(f"Deployments no pool {WORK_POOL}: coleta-clima/coleta-diaria "
          f"(06:00 {FUSO}) e indenizacao/indenizacao (sem agenda).")
    print(f"Automation {NOME_AUTOMATION}: coleta Completed -> indenizacao.")
