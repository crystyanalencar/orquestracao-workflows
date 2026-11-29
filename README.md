# Orquestração de Workflows

Atividades da disciplina de Orquestração de Workflows (Apache Airflow). Cada atividade fica numa
pasta própria e sobe sozinha, sem depender das outras; o `README.md` de cada uma diz como.

| Atividade | O que é |
|---|---|
| [`atividade-01`](atividade-01/) | Pipeline diário de métricas de preço por categoria (FakeStore API → PostgreSQL), com retry e backoff, Dynamic Task Mapping, pool, TaskGroups e gravação idempotente |
| [`atividade-02`](atividade-02/) | Airflow distribuído com CeleryExecutor (scheduler e workers em projetos separados), captura paralela de usuários, produtos e carrinhos, e autoscaler próprio de 1 a 5 workers que esvazia o worker antes de removê-lo |

## Como avaliar uma atividade

Requisito: Docker com Docker Compose v2 (no Windows, dentro do WSL). Clone uma vez e entre na pasta
da atividade; todos os comandos de cada uma rodam de dentro da pasta dela.

```bash
git clone https://github.com/crystyanalencar/orquestracao-workflows.git
cd orquestracao-workflows/atividade-02    # ou atividade-01
```

| Atividade | Passo a passo | Decisões e evidências |
|---|---|---|
| 01 | [`atividade-01/README.md`, "Como rodar"](atividade-01/README.md#como-rodar) | [`atividade-01/docs/`](atividade-01/docs/) |
| 02 | [`atividade-02/README.md`, "Como rodar"](atividade-02/README.md#como-rodar) | [`atividade-02/docs/`](atividade-02/docs/) (relatório em PDF, `decisoes.md`, prints) |

As atividades usam a mesma porta (8080): rode uma por vez e dê `down` na anterior.
