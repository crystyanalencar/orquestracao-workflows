# Atividade 02: Airflow distribuído com autoscaling de workers

Na Black Friday, o volume do marketplace foi 8 vezes o normal e, com 2 workers fixos, as tasks
passaram mais de uma hora na fila. Manter 5 workers ligados o dia todo resolveria o pico, mas
pagaria máquina ociosa. Esta atividade monta o Airflow com CeleryExecutor em "máquinas" separadas
e um autoscaler que faz a capacidade acompanhar a demanda (de 1 a 5 workers) sem perder task.

A DAG `marketplace_captura` captura usuários, produtos e carrinhos da
[FakeStore API](https://fakestoreapi.com) em paralelo e grava num Postgres próprio.

```mermaid
flowchart LR
    subgraph m1["Máquina 1: airflow-scheduler"]
        S[scheduler] --> R[(Redis<br/>fila)]
        S --- PG[(Postgres<br/>metadados)]
        W[webserver :8080] --- PG
        F[Flower :5555]
        DB[(Postgres<br/>marketplace :5434)]
    end
    subgraph m2["Máquina 2: airflow-workers"]
        W1[worker 1] & W2[worker ...] & W5[worker 5]
    end
    A[autoscaler] -- "lê queued + running" --> PG
    A -- "sobe / esvazia / remove" --> m2
    R --> W1 & W2 & W5
    W1 & W2 & W5 -- grava --> DB
```

O porquê de cada escolha está em [`docs/decisoes.md`](docs/decisoes.md). O relatório com as
evidências de cada etapa está em [`docs/relatorio.md`](docs/relatorio.md) (e em PDF, para a
entrega); as saídas e os prints, em [`docs/evidencias/`](docs/evidencias/).

## Estrutura

```
atividade-02/
  comum/airflow.env             variáveis do Airflow, iguais em todas as máquinas
  maquina-1-scheduler/          pilha central + banco de destino + DAG
  maquina-2-workers/            workers fixos (3) ou dinâmicos (--scale)
  autoscaler/                   regra.py (decisão pura) + autoscaler.py (laço e adaptadores)
  scripts/                      disparo do pico, consulta das tasks do pico, gráfico
  tests/                        pytest (rodam em container)
```

## Pré-requisitos

- Linux ou WSL 2 com Docker Engine e Docker Compose v2. O clone fica no sistema de arquivos do
  Linux (no WSL, fora de `/mnt/c`).
- Portas livres: 8080 (UI), 5555 (Flower), 8081 (Redis Commander), 5432, 5434 e 6379.
- Uns 5 GB de memória livre para a máquina 1 com 5 workers.

## Como rodar

Sempre a partir de `atividade-02/`. A máquina 1 sobe primeiro e cai por último: ela é dona da rede.

```bash
git clone -b atividade-02 https://github.com/crystyanalencar/orquestracao-workflows.git
cd orquestracao-workflows/atividade-02

# 1. Máquina 1 (esperar tudo "healthy", ~1 min)
docker compose -f maquina-1-scheduler/docker-compose.yaml up -d
docker compose -f maquina-1-scheduler/docker-compose.yaml ps
```

- UI: <http://localhost:8080>, usuário `airflow`, senha `airflow`. Flower: <http://localhost:5555>.
- A DAG nasce pausada. Despausar cria a execução agendada do último intervalo das 06:00.

Depois, **um** dos modos de workers (os dois usam o mesmo projeto, `airflow-workers`: dar `down`
num antes de subir o outro):

```bash
# 2a. Três workers fixos
docker compose -f maquina-2-workers/docker-compose-workers-fixos.yaml up -d

# 2b. Workers dinâmicos, na quantidade que quiser
docker compose -f maquina-2-workers/docker-compose-workers-dinamicos.yaml up -d --scale airflow-worker=5

# 2c. Autoscaler (sobe e remove os workers dinâmicos sozinho; não usar --scale à mão com ele no ar)
ATIVIDADE_DIR=$PWD docker compose -f autoscaler/docker-compose.yaml up -d --build
docker logs -f airflow-autoscaler
```

Simular o pico e conferir que nada se perdeu:

```bash
scripts/disparar_pico.sh 5 20        # 5 execuções simultâneas, 20 s de processamento por captura
docker exec -i airflow-postgres psql -U airflow < scripts/consulta_pico.sql   # anomalias = 0
scripts/grafico_pico.sh              # autoscaler/saida/autoscaling.png
```

A consulta soma **todos** os picos (`run_id` `pico-*`) que estão no banco de metadados. Para ler
só um pico, rode-a num banco novo (máquina 1 recriada com `down -v`) ou filtre pelo número do fim
do `run_id`, que é o mesmo nas 5 execuções de um disparo.

## Testes

Com a máquina 1 no ar (os testes da DAG usam o banco de metadados):

```bash
docker compose -f maquina-1-scheduler/docker-compose.yaml run --rm testes
```

Cobrem a regra do autoscaler, o laço com adaptadores falsos (inclusive falhas de Docker, Celery e
banco), a estrutura da DAG (4 tasks, capturas paralelas, fuso, `catchup=False`), a transformação
(sem senha, itens do carrinho, preço) e o upsert.

## Encerrar

Na ordem inversa da subida, e **nunca** com `-v` sem querer apagar os bancos:

```bash
ATIVIDADE_DIR=$PWD docker compose -f autoscaler/docker-compose.yaml down
docker compose -f maquina-2-workers/docker-compose-workers-dinamicos.yaml down   # ou -fixos
docker compose -f maquina-1-scheduler/docker-compose.yaml down
```

## Requisitos do enunciado

| Requisito | Onde | Prova |
|---|---|---|
| Captura de Users, Products e Carts | 3 tasks de captura na DAG | E3 |
| Captura paralela | 3 tasks sem dependência entre si | E3 (Graph), E7 |
| CeleryExecutor com 3 workers fixos | `docker-compose-workers-fixos.yaml` | E2 |
| Interromper e destruir os workers | `down` | E4 |
| Workers dinâmicos: 5, depois 2 sem derrubar | `docker-compose-workers-dinamicos.yaml` + `--scale` | E5, E6 |
| Autoscaling de 1 a 5 sem perda, pico de 5 execuções × 20 s | `autoscaler/` | E7 e seção do autoscaler no relatório |
| TaskFlow API, XCom pequeno | DAG | código e testes |
| Fuso `America/Sao_Paulo`, `start_date`, `catchup=False` | DAG | código e testes |
| Relatório em PDF com prints | `docs/relatorio.md` | PDF |

O enunciado sugere `pendulum` para o fuso; foi usado `zoneinfo`, da biblioteca padrão, com o
mesmo efeito. O motivo está em [`docs/decisoes.md`](docs/decisoes.md#zoneinfo-em-vez-de-pendulum).
