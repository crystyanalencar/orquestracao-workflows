# Orquestração de Workflows

Atividades da disciplina de Orquestração de Workflows (Apache Airflow e Prefect). Cada atividade
fica numa pasta própria e sobe sozinha, sem depender das outras; o `README.md` de cada uma diz como.

| Atividade | O que é |
|---|---|
| [`atividade-01`](atividade-01/) | Pipeline diário de métricas de preço por categoria (FakeStore API → PostgreSQL), com retry e backoff, Dynamic Task Mapping, pool, TaskGroups e gravação idempotente |
| [`atividade-02`](atividade-02/) | Airflow distribuído com CeleryExecutor (scheduler e workers em projetos separados), captura paralela de usuários, produtos e carrinhos, e autoscaler próprio de 1 a 5 workers que esvazia o worker antes de removê-lo |
| [`atividade-03`](atividade-03/) | Prefect 3.7.6 em Docker (server com Postgres e workers num work pool): coleta climática paralela em duas fontes com conferência entre elas, limite de taxa e regra de falha geral, e indenização de seguro paramétrico disparada por Automation só quando a coleta termina com sucesso |
| [`lab-encontro06`](lab-encontro06/) | Laboratório do Encontro 06 (atividade extra): MLflow 3.18.1 para tracking, comparação, Model Registry com alias `@champion`, autolog, MLflow Projects e serving, e flow Prefect que treina 3 modelos em paralelo e só promove o melhor se passar no limiar |

## Como avaliar uma atividade

Requisito: Docker com Docker Compose v2 (no Windows, dentro do WSL). Clone uma vez e entre na pasta
da atividade; todos os comandos de cada uma rodam de dentro da pasta dela.

```bash
git clone https://github.com/crystyanalencar/orquestracao-workflows.git
cd orquestracao-workflows/atividade-03    # ou atividade-01, atividade-02
```

| Atividade | Passo a passo | Decisões e evidências |
|---|---|---|
| 01 | [`atividade-01/README.md`, "Como rodar"](atividade-01/README.md#como-rodar) | [`atividade-01/docs/`](atividade-01/docs/) |
| 02 | [`atividade-02/README.md`, "Como rodar"](atividade-02/README.md#como-rodar) | [`atividade-02/docs/`](atividade-02/docs/) (relatório em PDF, `decisoes.md`, prints) |
| 03 | [`atividade-03/README.md`, "Como rodar"](atividade-03/README.md#como-rodar) | [`atividade-03/docs/`](atividade-03/docs/) (`decisoes.md`, prints) e [`evidencias.pdf`](atividade-03/evidencias.pdf) |
| Lab 06 | [`lab-encontro06/README.md`, "Como rodar"](lab-encontro06/README.md#como-rodar) | [`lab-encontro06/docs/evidencias.pdf`](lab-encontro06/docs/evidencias.pdf) |

As atividades disputam portas do host (8080 nas 01 e 02, 5434 nas três): rode uma por vez e dê
`down` na anterior. O Lab 06 não usa Docker: roda num `.venv` Python, nas portas 5000, 5001 e 4200.
