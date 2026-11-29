# Atividade 02: Airflow distribuído

**Disciplina:** Orquestração de Workflows · Pós-graduação em Engenharia de IA e MLOps

**Aluno:** Crystyan Alencar

**Data:** 29/11/2026

**Código:** <https://github.com/crystyanalencar/orquestracao-workflows/tree/atividade-02/atividade-02>

## Visão geral

A Calango Investimentos precisa que a capacidade de processamento do marketplace acompanhe a
demanda: na Black Friday, 2 workers fixos deixaram tasks mais de uma hora na fila, e 5 workers
ligados o dia todo pagariam máquina ociosa.

A solução tem três partes:

- **Pipeline:** a DAG `marketplace_captura` (TaskFlow API) captura `users`, `products` e `carts`
  da FakeStore API em três tasks paralelas e grava num Postgres de destino (`marketplace`), com
  upsert. Uma quarta task, `resumo`, recebe os três retornos (metadados pequenos via XCom) e
  registra quantos registros cada captura gravou e em qual worker ela rodou.
- **Airflow distribuído (CeleryExecutor):** a máquina 1 (`airflow-scheduler`) tem o banco de
  metadados, o Redis (fila), o webserver, o scheduler, o triggerer, o Flower e o banco de destino.
  A máquina 2 (`airflow-workers`) tem só os workers, que entram na rede da máquina 1. São projetos
  Docker Compose separados, cada um com seu próprio carregamento.
- **Autoscaler:** um container que, a cada 5 s, lê a demanda no banco de metadados e ajusta o
  número de workers entre 1 e 5, esvaziando o worker antes de removê-lo.

Ambiente: WSL 2 com Docker Engine; Airflow 2.10.3, Postgres 13, Redis 7.2. Concorrência de
**2 tasks por worker**, para que cada worker represente uma máquina de capacidade limitada e o
pico gere fila. Todas as etapas abaixo foram executadas em sequência, a partir de um ambiente
zerado (volumes recriados), em 29/11/2026.

| Etapa | O que mostra |
|---|---|
| E1 | Máquina 1 no ar, sozinha |
| E2 | 3 workers fixos |
| E3 | Captura paralela, uma task em cada worker |
| E4 | Workers interrompidos e destruídos |
| E5 | 5 workers dinâmicos |
| E6 | Redução para 2 sem derrubar os serviços |
| E7 | Autoscaling de 1 a 5 e de volta a 1 no pico, sem perder task |

## E1. Máquina 1: carregamento separado dos serviços centrais

A máquina 1 sobe sozinha, sem nenhum worker. O `up` cria a rede e os volumes do zero; o
`airflow-dist-init` prepara o banco, cria o usuário da UI e termina (`Exited`). No segundo `ps`,
dois minutos depois, todos os serviços estão `healthy`.

![E1: up e ps da máquina 1](evidencias/E1/E1-terminal.png)

*Figura 1: `docker compose up -d` e `docker compose ps` em `maquina-1-scheduler/`.*

## E2. Três workers fixos (CeleryExecutor)

A máquina 2 sobe em outro projeto Compose (`docker-compose-workers-fixos.yaml`), com
`airflow-worker-1`, `-2` e `-3`, todos lendo o mesmo `comum/airflow.env` da máquina 1
(executor, banco, broker e chaves).

![E2: up e ps dos workers fixos](evidencias/E2/E2-terminal.png)

*Figura 2: os 3 workers fixos sobem e ficam `healthy`.*

![E2: Flower com 3 workers online](evidencias/E2/E2-flower-3-workers.png)

*Figura 3: Flower, aba Workers: `celery@worker-1`, `-2` e `-3` online.*

## E3. Captura paralela de usuários, produtos e carrinhos

A DAG foi despausada pela API (`PATCH .../dags/marketplace_captura`). Com `catchup=False`,
despausar cria na hora a execução agendada do último intervalo das 06:00
(`scheduled__2026-11-28T09:00:00+00:00`, ou seja, 28/11 06:00 em Brasília). As três capturas não
dependem umas das outras: o scheduler as colocou na fila juntas, e cada uma foi pega por um worker
diferente, no mesmo instante (13:15:24 UTC). O `resumo` só começa depois das três e registra no
log, a partir dos retornos (XCom), quantos registros cada captura gravou e onde rodou. O banco de
destino ficou com 10 usuários, 20 produtos, 7 carrinhos e 14 itens.

![E3: despausa, tasks por worker, resumo e contagens](evidencias/E3/E3-terminal.png)

*Figura 4: de cima para baixo: a despausa pela API; as 4 task instances, todas `success` na
primeira tentativa, com o worker de cada uma; a tabela do `resumo`; as contagens no banco de
destino.*

![E3: Graph da execução](evidencias/E3/E3-graph-execucao.png)

*Figura 5: Graph da execução agendada: as três capturas em paralelo alimentam o `resumo`, todas
em success.*

## E4. Interromper e destruir os workers

![E4: down dos workers fixos](evidencias/E4/E4-terminal.png)

*Figura 6: `down` dos workers fixos: os 3 containers foram parados e **removidos** (`Removed`).
O `docker ps -a` não lista nenhum worker, nem parado, e o `ps` do projeto dos workers sai vazio.
A máquina 1 continua no ar.*

## E5. Workers dinâmicos: 5

O segundo compose da máquina 2 (`docker-compose-workers-dinamicos.yaml`) tem **um único serviço**,
`airflow-worker`, sem nome de container fixo, replicado com `--scale`. Sem hostname fixo, cada
worker dinâmico se registra no Celery com o ID do container; o `docker ps` da figura 7 liga um
nome ao outro.

![E5: 5 workers dinâmicos](evidencias/E5/E5-terminal.png)

*Figura 7: `up -d --scale airflow-worker=5`: os 5 workers `healthy`, e a tabela ID × nome do
container.*

![E5: Flower com 5 workers online](evidencias/E5/E5-flower-5-workers.png)

*Figura 8: Flower: os 5 workers dinâmicos online, com os mesmos IDs da figura 7. Os offline são
workers que o Flower já tinha visto e guarda até ser reiniciado: os 3 fixos da E2 e um worker de
uma subida anterior sem `--scale`, já removido.*

## E6. Reduzir para 2 sem derrubar os serviços

Com a DAG ociosa, o mesmo comando com `--scale` menor.

![E6: redução para 2](evidencias/E6/E6-terminal.png)

*Figura 9: `up -d --scale airflow-worker=2`: os workers 1 e 2 seguem rodando (`Running`, no ar há
4 minutos, sem reinício); os workers 3, 4 e 5 são removidos. Toda a máquina 1 continua no ar há
27 minutos: nada foi derrubado.*

![E6: Flower com 2 workers online](evidencias/E6/E6-flower-2-workers.png)

*Figura 10: Flower: os 2 workers que ficaram, online; os 3 removidos passam a offline.*

Reduzir com `--scale` funciona com a DAG ociosa, mas o Docker escolhe sozinho quais containers
parar, inclusive um que esteja rodando task. A escala automática (E7) não usa esse caminho.

## E7. Escala automática no pico

### A abordagem

**Em que informação se baseia.** Na demanda que o próprio Airflow registra: o número de task
instances em `queued` ou `running` no banco de metadados. É o mesmo sinal que o Helm chart oficial
do Airflow entrega ao KEDA no Kubernetes. A cada 5 s:

`workers desejados = mínimo 1, máximo 5, de ceil((queued + running) / 2)`

(2 é a concorrência de cada worker.) A fila do Redis seria um sinal pior, porque não conta o que já
está rodando; a CPU também, porque não diz nada de uma task que só espera a API responder.

**Quando aumenta.** Assim que os desejados passam dos workers ativos, o autoscaler sobe de uma vez
até o número desejado (`docker compose up -d --no-recreate --scale airflow-worker=N`), sem esperar.
Subir tarde é justamente o problema da Black Friday.

**Quando diminui.** Só depois de a demanda ficar **60 s seguidos** abaixo da capacidade, e **um
worker por vez**; qualquer oscilação zera a contagem. Para não perder trabalho, a descida não usa
`--scale` (que pararia um container qualquer). O autoscaler:

1. escolhe o worker com menos tasks (`celery inspect active` + `reserved`);
2. tira esse worker da fila (`celery control cancel_consumer`): ele termina o que tem, mas não
   pega nada novo;
3. espera ele ficar ocioso (no máximo 10 min; se estourar, devolve o worker à fila e desiste);
4. só então o para (`docker stop -t 120`) e o remove.

Se a demanda voltar no meio de um esvaziamento, o worker volta para a fila antes de qualquer
container novo subir. Por baixo disso há mais duas proteções: o worker recebe o sinal de parada em
modo *warm shutdown* (`DUMB_INIT_SETSID=0`: só o processo principal do Celery recebe o SIGTERM, e
ele espera as tasks em execução terminarem) e tem 120 s de folga antes de ser morto.

**Alternativas consideradas.**

| Abordagem | Por que não |
|---|---|
| Script no host ajustando `--scale` | O `--scale` para um container qualquer, inclusive ocupado; o esvaziamento teria de ser refeito em shell |
| `celery worker --autoscale` | Ajusta processos **dentro** de um worker, não o número de workers, que é o que a diretoria limita |
| KEDA + Helm chart no Kubernetes | É o padrão de produção (e o sinal usado aqui é o dele), mas exige migrar a pilha inteira para Kubernetes |

A decisão (quanto subir, quando descer) é uma função pura, separada do código que fala com Docker,
Celery e Postgres, e tem testes para cada caso: limites 1 e 5, pico, folga dentro e fora dos 60 s,
descida de um em um, oscilação e cancelamento de esvaziamento. O laço é testado com adaptadores
falsos que simulam falhas (banco fora do ar, worker que não responde): nenhuma falha derruba o
autoscaler. O porquê de cada escolha está em `docs/decisoes.md`.

### Antes do pico: 1 worker

Os workers dinâmicos da E6 foram derrubados e o autoscaler subiu. Sem demanda, ele garantiu o
mínimo: subiu 1 worker e passou a decidir `manter` a cada 5 s.

![E7: autoscaler no ar com 1 worker](evidencias/E7/E7-terminal-antes.png)

*Figura 11: `down` dos workers dinâmicos, build e `up` do autoscaler, o log dele (`ativos=1`,
`acao=manter`) e o `docker ps` com 1 worker.*

![E7: Flower antes do pico](evidencias/E7/E7-flower-antes.png)

*Figura 12: Flower antes do pico: 1 worker online (`celery@5741195cd8ab`).*

### O pico

Cinco execuções disparadas **ao mesmo tempo** pela API REST (`scripts/disparar_pico.sh 5 20`, com
`curl` em paralelo), cada captura com 20 s de processamento simulado: 5 × 3 = 15 tasks de captura,
demanda de 8 workers, limitada a 5.

![E7: disparo e log do autoscaler no pico](evidencias/E7/E7-terminal-pico.png)

*Figura 13: o disparo das 5 execuções (10:45:11) e o log do autoscaler ao vivo.*

O que o log mostra:

- **10:45:14**, 3 s depois do disparo: `queued=15`, `desejado=5`, `acao=subir`. O autoscaler pediu
  os 4 workers que faltavam de uma vez.
- **10:45:17 a 10:45:32**: os 4 novos ainda iniciando (o boot de um worker do Airflow leva de 30 a
  40 s); só o worker que já existia trabalha (`running=2`).
- **10:45:43**: `running=10`. Os 5 workers rodam 10 tasks ao mesmo tempo (5 × 2 vagas).
- **10:46:22**: fila e execução zeradas, 71 s depois do disparo. A demanda cai para 1 worker, mas
  os 5 continuam de pé: começa a contagem de 60 s.

![E7: Flower no pico](evidencias/E7/E7-flower-pico.png)

*Figura 14: Flower no pico: 5 workers online, cada um com 2 tasks ativas (10 no total).*

![E7: Flower logo após o pico](evidencias/E7/E7-flower-fim-pico.png)

*Figura 15: Flower logo depois do pico, ainda com os 5 workers: nenhuma task ativa, nenhuma falha,
nenhum retry, e as tasks distribuídas entre eles.*

### Depois do pico: de volta a 1

Com a demanda zerada, o autoscaler esperou os 60 s e removeu um worker por vez, cada um esvaziado
antes de sair: `acao=esvaziar` (sai da fila) e, 8 a 9 s depois, `acao=remover` (já ocioso, é parado e
removido). Os 4 workers saíram entre 10:47:30 e 10:51:40.

![E7: subida e descida no log, consulta e ps](evidencias/E7/E7-terminal-descida.png)

*Figura 16: de cima para baixo: o log filtrado nas decisões (partida com 1 worker, a subida para 5
e os 4 pares esvaziar → remover); a consulta das tasks do pico (`anomalias = 0` de 20); o
`docker ps` com 1 worker, o autoscaler e a máquina 1; a geração do gráfico.*

![Gráfico do autoscaling](evidencias/E7/pico.png)

*Figura 17: demanda (azul, eixo esquerdo) e workers ativos (vermelho, eixo direito) no tempo,
gerados do CSV do autoscaler. A demanda salta para 15; os workers vão de 1 a 5 e voltam a 1 em
degraus, um por vez; as faixas cinza são os esvaziamentos.*

![E7: Flower depois do pico](evidencias/E7/E7-flower-pos-pico.png)

*Figura 18: Flower depois do pico: só `celery@26e5c58af8c1` online; os 4 removidos, offline.*

### Nenhuma task perdida

A consulta `scripts/consulta_pico.sql` (figura 16) lê no banco de metadados todas as task instances
das execuções `pico-*` e conta como anomalia qualquer uma que não terminou em `success` **na
primeira tentativa**: um retry que escondesse uma task morta contaria como perda. Resultado:
**0 anomalias em 20** task instances (5 execuções × 4 tasks), distribuídas pelos 5 workers (7, 4,
4, 3 e 2 tasks). A listagem completa está em `evidencias/E7/consulta-pico.txt`.

![E7: execuções do pico](evidencias/E7/E7-execucoes-pico.png)

*Figura 19: Browse > DAG Runs: as 5 execuções `pico-*` em success, disparadas pela API (Run Type
`manual`, External Trigger `True`, `atraso_segundos: 20`), e a execução agendada da E3
(`scheduled`, External Trigger `False`).*

![E7: Graph de uma execução do pico](evidencias/E7/E7-graph-pico.png)

*Figura 20: Graph da execução `pico-2`: as 4 tasks em success. À esquerda, o grid das 6 execuções,
todas verdes.*

## Em produção

O autoscaler desta atividade reproduz, em Docker Compose, o padrão de produção. Num ambiente real:

- **Kubernetes com o Helm chart oficial do Airflow e KEDA.** O KEDA lê a mesma consulta no banco
  de metadados e ajusta o número de réplicas dos workers. O autoscaler próprio deixaria de existir.
- **Descida sem perda.** No chart, a garantia na descida é o `terminationGracePeriodSeconds`
  (600 s por padrão): o worker recebe o SIGTERM e o Celery termina o que estava rodando. Task mais
  longa que esse prazo morre. O esvaziamento feito aqui (tirar da fila antes de parar) é mais
  seguro; no Kubernetes, o equivalente é um `preStop` que cancela o consumo e espera.
- **Banco de metadados e fila gerenciados** (Postgres e Redis do provedor de nuvem), com backup e
  alta disponibilidade, em vez de containers na mesma máquina.
- **Sem acesso ao socket do Docker.** Aqui o autoscaler opera o Docker pelo socket, o que equivale
  a root no host: aceitável num laboratório, não em produção.

## Observação sobre o fuso

O enunciado pede `pendulum` para o fuso. Foi usado `zoneinfo.ZoneInfo("America/Sao_Paulo")`, da
biblioteca padrão do Python, que o Airflow 2.10 aceita com o mesmo efeito: agenda ancorada em
Brasília (`0 6 * * *` = 06:00 em Brasília), `start_date` com fuso e `catchup=False`. A DAG mostra
o fuso `America/Sao_Paulo`, e há teste que confere isso.
