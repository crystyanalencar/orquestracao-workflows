# Decisões de projeto

O porquê de cada escolha da Atividade 02. O que foi feito e as provas estão no
[`relatorio.md`](relatorio.md) e em [`evidencias/`](evidencias/); aqui fica o raciocínio, inclusive
o que foi descartado.

## Pilha: a do lab do Encontro 04, enxugada

A máquina 1 parte do compose do laboratório (Postgres de metadados, Redis, Redis Commander, init,
webserver, scheduler, triggerer, Flower), com as mesmas imagens: `apache/airflow:2.10.3`,
`postgres:13`, `redis:7.2`. Mudar a base às vésperas da entrega só traria risco; o que a atividade
pede (CeleryExecutor, workers separados) o lab já tem.

As "máquinas" são **projetos Docker Compose separados** na mesma máquina física:

- `airflow-scheduler` (máquina 1) é dono da rede `airflow-scheduler_airflow-net`;
- `airflow-workers` (máquina 2) entra nessa rede como `external`;
- `airflow-autoscaler` é um terceiro projeto, para não ser afetado pelo `--scale` dos workers.

Em máquinas de verdade, as pastas `dags/`, `logs/` e `plugins/` seriam compartilhadas pela rede
(NFS, por exemplo); aqui os dois projetos montam as mesmas pastas.

As variáveis do Airflow (executor, banco, broker, chaves, Connection) ficam num arquivo só,
`comum/airflow.env`, lido pela máquina 1, pelos workers e pelos testes. Duas cópias divergiriam,
e um worker com `FERNET_KEY` diferente do scheduler não consegue ler as Connections.

## Banco de destino `marketplace`

Um Postgres próprio (`postgres-marketplace`, porta 5434), separado do banco de metadados: dado de
negócio não divide banco com o estado interno do Airflow. As tabelas nascem do
`sql/init-marketplace.sql` na criação do volume.

- **Quatro tabelas:** `usuarios`, `produtos`, `carrinhos` e `carrinho_itens`. Um carrinho da API
  traz uma lista de produtos; ela vira linhas em `carrinho_itens`, com PK
  (`carrinho_id`, `produto_id`). Os itens também são gravados com upsert, e na mesma transação
  saem só os que não vieram mais na API. "Apagar tudo e inserir de novo" seria mais simples, mas
  quebra no pico: duas execuções apagam ao mesmo tempo, as duas inserem, e a segunda bate na PK.
- **Upsert** (`ON CONFLICT (id) DO UPDATE`): rodar N vezes dá o mesmo resultado. No pico, 5
  execuções gravam os mesmos `id` ao mesmo tempo, sem erro de chave nem duplicata (E7).
- **Sem chave estrangeira entre entidades.** As três capturas são paralelas: um carrinho pode ser
  gravado antes do usuário dele. Com FK, a ordem de chegada viraria erro.
- **Sem a senha.** A FakeStore devolve `password` em texto puro em `/users`. O campo é descartado
  na transformação e não existe na tabela: dado sensível que o negócio não usa não se guarda
  (princípio da necessidade da LGPD). Há teste para isso.

## DAG `marketplace_captura`

- **TaskFlow** (`@dag`/`@task`): três capturas sem dependência entre si, e um `resumo` que recebe
  os três retornos. As dependências saem da chamada das funções, como o enunciado pede.
- **XCom pequeno:** cada captura devolve só metadados (`entidade`, `registros`, `worker`, `inicio`,
  `fim`). Os dados vão direto para o banco, nunca pelo XCom.
- **`atraso_segundos`** (`Param`, inteiro de 0 a 60, padrão 0): espera entre buscar e gravar,
  para simular processamento. A execução agendada usa 0; o pico usa 20. O teto de 60 s vem da
  conta do pior caso de uma task: 60 s de atraso, até 30 s esperando a API (timeout do `requests`)
  e uns 10 s para o Airflow iniciar a task, cerca de 100 s, dentro dos 120 s de desligamento a
  quente (abaixo). Assim nenhuma task simulada passa do prazo antes do SIGKILL.
- **`retries=2` com backoff exponencial**, para falha passageira da API. É o certo em produção, mas
  a prova de "sem perda" não se apoia nisso: ela exige `try_number = 1` em todas as tasks do pico.
  Retry escondendo task morta contaria como perda.
- **`schedule="0 6 * * *"`, `catchup=False`, `start_date` com fuso `America/Sao_Paulo`.**

### `zoneinfo` em vez de `pendulum`

O enunciado sugere `pendulum`. O fuso foi feito com `zoneinfo.ZoneInfo("America/Sao_Paulo")`, da
biblioteca padrão. O Airflow 2.10 aceita `datetime` com `zoneinfo` e o efeito pedido é o mesmo:
agenda ancorada em Brasília, `start_date` com fuso e `catchup=False`. Mesma escolha da
Atividade 01; há teste que confere o fuso da DAG.

## Concorrência 2 por worker

`AIRFLOW__CELERY__WORKER_CONCURRENCY=2`. O padrão é 16: um worker sozinho absorveria as 15 tasks
do pico e o autoscaler não teria motivo para subir nada. Com 2 vagas, cada worker representa uma
máquina de capacidade limitada, e o pico de 15 tasks pede 8 workers, limitados a 5 pela diretoria.
É uma escolha de simulação, declarada como tal.

## Desligamento a quente dos workers

Três camadas impedem que remover um worker mate uma task:

1. **Esvaziamento pelo autoscaler** (abaixo): o worker sai da fila e só é removido ocioso.
2. **`DUMB_INIT_SETSID: "0"`** em todo worker. Na imagem oficial, o padrão (`1`) faz o `dumb-init`
   mandar o SIGTERM do `docker stop` para o grupo de processos inteiro, inclusive para as tasks em
   execução, que morrem. Com `0`, só o processo principal do Celery recebe o sinal e faz o
   *warm shutdown*: para de pegar task e espera as que estão rodando. A documentação da imagem
   recomenda isso para workers Celery, com o comando `celery worker`.
3. **`stop_grace_period: 120s`** (e `docker stop -t 120` no autoscaler): tempo de sobra antes do
   SIGKILL.

## Connection por variável de ambiente

`AIRFLOW_CONN_MARKETPLACE_DADOS` no `comum/airflow.env`. A alternativa, criar a Connection pelo CLI
no `airflow-init`, falha no segundo `up` (a Connection já existe), o init sai com código diferente
de 0 e, pelo `service_completed_successfully`, nada mais sobe. Por variável, ela existe para todos
os processos sem passo de criação.

## API REST com basic auth

`AIRFLOW__API__AUTH_BACKENDS` inclui `basic_auth`. O padrão do 2.10 aceita só sessão do navegador,
e o disparo do pico por `curl` voltaria 401.

## Disparo do pico pela API, em paralelo

`scripts/disparar_pico.sh N ATRASO` faz N `POST /api/v1/dags/marketplace_captura/dagRuns` ao mesmo
tempo (`curl` em segundo plano e `wait`), com `conf={"atraso_segundos": ATRASO}` e `run_id`
`pico-<n>-<timestamp>`. Disparar com `airflow dags trigger` via `docker exec` levaria de 5 a 10 s
por chamada só para carregar o CLI, e os disparos sairiam escalonados, não simultâneos.

A DAG é despausada no E3. Com `catchup=False`, despausar cria na hora a execução agendada do
último intervalo das 06:00; essa é a execução do E3. Por isso ela aparece como `scheduled`
(External Trigger = False), e as do pico como `manual` (External Trigger = True).

## Autoscaler

### Abordagens consideradas

| Abordagem | O que faz | Decisão |
|---|---|---|
| **Autoscaler em Python, em container** | A cada 5 s calcula os workers necessários a partir do banco de metadados; sobe na hora e, para descer, esvazia o worker antes de removê-lo | **Escolhida.** Mesmo sinal e mesmos limites do padrão de mercado (KEDA no Helm chart oficial), roda no compose do lab, e a descida é mais segura que a do chart |
| Script bash no host com `--scale` | Laço que ajusta `--scale` | O `--scale` para um container qualquer, inclusive ocupado. Seria preciso reescrever o esvaziamento em bash, fora da pilha |
| `celery worker --autoscale` | Ajusta **processos** dentro de um worker | Não muda o número de workers (containers), que é o que a diretoria limita (1 a 5). Não atende |
| KEDA + Helm chart oficial em Kubernetes | Padrão de produção | Exige migrar a pilha inteira (cluster, Helm, KEDA) e o enunciado parte do compose. Fica como referência para produção |

### Em que informação se baseia

Na demanda registrada pelo próprio Airflow: quantas task instances estão em `queued` ou `running`
no banco de metadados. É o mesmo sinal que o Helm chart oficial dá ao KEDA
(`ceil(count(*) / worker_concurrency)` sobre `task_instance` em `running` ou `queued`, conferido
no `values.yaml` da versão 1.15.0). Fila do Redis ou CPU dos workers seriam sinais piores: a fila
não mostra o que já está rodando, e CPU não diz nada de task que só espera I/O.

`desejado = min(5, max(1, ceil((queued + running) / 2)))`

### Quando aumenta

Assim que `desejado` passa dos workers ativos: o autoscaler sobe direto até `desejado`, sem
esperar (`docker compose up -d --no-recreate --scale airflow-worker=N`). Subir cedo custa pouco;
subir tarde deixa tarefa na fila, que é o problema da Black Friday.

### Quando diminui

Só depois de a demanda ficar **60 s seguidos** abaixo da capacidade, e **um worker por vez**
(a contagem recomeça a cada descida). Qualquer oscilação zera a contagem. A espera evita o
sobe-e-desce entre execuções próximas.

A descida não usa `--scale` menor, que pararia um container qualquer. O autoscaler:

1. escolhe o worker ativo com menos tasks (`celery inspect active` + `reserved`);
2. manda `celery control cancel_consumer default` para ele: o worker para de pegar task nova;
3. espera `active` e `reserved` ficarem vazios (no máximo 10 min; se estourar, `add_consumer`
   devolve o worker à fila e a descida é abortada);
4. só então `docker stop -t 120` e `docker rm`.

Se a demanda voltar a subir no meio de um esvaziamento, ele é cancelado (`add_consumer`) antes de
qualquer container novo: o worker que já está de pé é a vaga mais rápida.

### Desenho do código

- `regra.py`: a decisão como **função pura** (demanda e estado entram, ação sai), sem I/O. É o
  que tem mais casos e foi escrito com testes primeiro: limites 1 e 5, pico, folga dentro e fora
  dos 60 s, descida de um em um, oscilação, cancelamento de esvaziamento.
- `autoscaler.py`: o laço e os adaptadores (Postgres, Docker CLI, Celery CLI), injetados. Nos
  testes, os adaptadores são falsos e simulam falhas: banco fora do ar, worker que não responde,
  worker novo ainda não registrado no Celery. Nenhuma falha de I/O derruba o laço: vira uma linha
  `acao=erro` e o ciclo seguinte tenta de novo.
- **Partida:** todo worker existente recebe `add_consumer`. Se o autoscaler anterior morreu no
  meio de um esvaziamento, o worker teria ficado fora da fila para sempre.
- **Registro:** uma linha por ciclo no log e no `saida/autoscaler.csv`, de onde
  `scripts/grafico_pico.sh` gera o gráfico do pico.

### Acesso ao socket do Docker

O autoscaler monta `/var/run/docker.sock`, o que equivale a root no host. Aceitável num
laboratório local; em produção, o papel é do orquestrador (KEDA no Kubernetes, autoscaling do
provedor) ou de um proxy do socket que libere só as chamadas necessárias.

A pasta `atividade-02` é montada no container **no mesmo caminho absoluto do host**
(`ATIVIDADE_DIR=$PWD`): quem executa o `docker compose` chamado de dentro do container é o daemon
do host, que resolve os caminhos relativos do compose dos workers (`../maquina-1-scheduler/dags`)
como caminhos do host. Com caminho diferente, os workers criados pelo autoscaler subiriam sem DAGs.
A variável também evita caminho fixo no repo.

## Execução do pico (E7)

Os parâmetros do enunciado bastaram (`disparar_pico.sh 5 20`): 5 execuções × 3 capturas = 15
tasks de 20 s, demanda de 8 workers, limitada a 5.

O risco previsto era o pico acabar antes de os workers novos ficarem prontos (o boot de um worker
do Airflow leva de 30 a 40 s), e o plano B era 10 execuções ou 60 s de atraso. Não foi preciso:
os 5 workers chegaram a rodar 10 tasks ao mesmo tempo (`running=10`), e as 20 task instances do
pico terminaram em `success` com `try_number = 1`.

O roteiro completo (E1 a E7) foi executado duas vezes, com o mesmo resultado. A primeira rodada
validou o roteiro; a segunda, a partir de um ambiente zerado (`down -v`), gerou as evidências do
relatório, com prints de terminal tirados durante a execução.

Depois da rodada de evidências, uma revisão final de código ajustou caminhos de falha que o pico
não exercita (falha ao gravar o CSV, falha ao registrar no meio de um aborto de esvaziamento, teto
de 5 containers quando um worker em esvaziamento não volta à fila) e baixou o teto do
`atraso_segundos` de 90 para 60 s. Cada ajuste tem teste; nenhum muda o comportamento no
caminho feliz que as evidências mostram.

## Teste de clone limpo

Antes da entrega, o branch foi clonado do GitHub numa pasta nova e o `README` seguido à risca até
o E3: máquina 1, workers fixos, uma execução da DAG (as 4 tasks em `success` na primeira tentativa,
cada captura num worker) e os testes (51 passaram). Confirma que o repo não depende de nada que
exista só na máquina de desenvolvimento. Os volumes Docker do teste eram os mesmos da pasta
original (mesmo nome de projeto); a subida a partir de bancos vazios já tinha sido provada na
rodada de evidências, que começou com `down -v`.

## Limitações conhecidas

Achadas na revisão de código. Nenhuma perde task. Ficaram de fora porque a correção traria mais
complexidade do que o laboratório pede:

- **Ciclo lento ao escolher quem esvaziar.** Cada `celery inspect` roda via `docker exec` e carrega
  o Airflow; no E7, o ciclo da escolha levou 33 s com 5 workers (10:46:57 a 10:47:30) e 18 s com
  2, e nesse intervalo o autoscaler não reage a um pico novo. Melhoria: um único `inspect` sem `-d`, lendo a
  resposta de todos os nós de uma vez.
- **Demanda do worker que esvazia.** As tasks que ainda rodam num worker em esvaziamento entram na
  demanda, mas a capacidade compara só os ativos. Com tasks longas, uma task nova pode cancelar um
  esvaziamento mesmo havendo vaga nos ativos, e a descida demora mais. Não há perda, só oscilação.
- **Parar o autoscaler no meio de um esvaziamento.** O `down` do autoscaler pode deixar um worker
  fora da fila. Na próxima partida ele devolve todos os workers à fila (`add_consumer`), então
  basta subir o autoscaler de novo; o `README` manda derrubar os workers logo depois dele.
