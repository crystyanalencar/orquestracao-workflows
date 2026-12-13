# Atividade 03: monitoramento climático da Calango Agro com Prefect

Pipeline em Prefect 3.7.6 que substitui o script do notebook do analista. Todo dia às 06:00
(America/Sao_Paulo) a **coleta** consulta, para cada município da carteira, a chuva dos 30 dias
anteriores e a prevista para 7 dias (Open-Meteo) e a temperatura atual em duas fontes
(Open-Meteo e OpenWeatherMap), confere uma com a outra e grava o resultado do dia no Postgres.
Quando a coleta termina com sucesso, uma Automation dispara a **indenização**, que lê as linhas
gravadas por aquela coleta e decide cada apólice: indenização, alerta, conferência manual ou sem
gatilho.

O raciocínio por trás de escolhas que não cabem aqui, inclusive o que foi descartado, está em
[`docs/decisoes.md`](docs/decisoes.md).

## Arquitetura

```mermaid
flowchart LR
    subgraph scheduler["scheduler (compose atividade03-scheduler)"]
        PS["prefect-server<br/>API, UI, agenda, Automation"]
        PG[("postgres<br/>banco prefect: metadados<br/>banco calango: resultados")]
        PI["prefect-init<br/>cria o work pool"]
        PS --> PG
        PI --> PS
    end

    subgraph workers["workers (compose atividade03-workers)"]
        W["worker<br/>imagem com os flows<br/>pool calango-agro"]
    end

    W -- "busca runs agendadas<br/>:4200" --> PS
    W -- "grava coleta e decisões<br/>:5434" --> PG
    W --> OM(["Open-Meteo"])
    W --> OWM(["OpenWeatherMap<br/>chave no Secret Block"])
```

```mermaid
flowchart LR
    A["agenda 06:00<br/>America/Sao_Paulo"] --> C["coleta-clima<br/>deployment coleta-diaria"]
    C -- "Completed" --> AU{{"Automation<br/>dispara-indenizacao"}}
    AU -- "coleta_flow_run_id" --> I["indenizacao<br/>deployment indenizacao"]
    C -- "Failed" --> X["nada dispara"]
```

- São dois projetos Docker Compose, como no laboratório. O scheduler orquestra e não executa
  flows; os workers executam e não agendam, e podem rodar em outra máquina.
- O código dos flows vai dentro da imagem dos workers (`Dockerfile`). O work pool é do tipo
  `process`, então o worker executa a run no próprio container, que já tem o código.
- Os dois flows não se chamam. A coleta grava no banco `calango` com o `flow_run_id` da run em
  cada linha, a Automation passa esse id para a indenização, e a indenização lê as linhas gravadas
  por aquela coleta. O enunciado cita a data de referência como exemplo de dado a trafegar; o id
  foi escolhido porque a data não distingue duas coletas do mesmo dia nem uma coleta que termina
  depois da meia-noite (ver [`docs/decisoes.md`](docs/decisoes.md)).
- O resultado fica no Postgres, no banco `calango`, separado do banco de metadados do Prefect.
  Qualquer worker alcança o banco pela rede (um volume Docker só serviria na mesma máquina), a
  auditoria é uma consulta SQL e não foi preciso acrescentar outro serviço. As Variables do
  Prefect, limitadas a 5.000 caracteres, não carregam dados.

### Coleta (`flows/coleta.py`)

1. Lê os municípios **únicos** da carteira: cada um é consultado uma vez, mesmo com várias
   apólices.
2. `buscar_open_meteo.map(...)` e `buscar_owm.map(...)`: uma task por município e por fonte,
   em paralelo, com `retries=3`, espera de 10, 30 e 60 s e variação aleatória.
3. Cada chamada ao OpenWeatherMap espera uma vaga do limite de taxa `owm-api` (global
   concurrency limit do Prefect, criado pelo `deploy.py`), inclusive nos retries. Antes de
   disparar as tasks, a coleta verifica se o limite está ativo, porque o Prefect ignora sem aviso
   um limite desativado na UI e as chamadas sairiam todas de uma vez.
4. Status por município:
   - `falha`: alguma fonte falhou depois das novas tentativas. Sem as duas não há conferência.
   - `suspeito`: temperaturas diferem mais de 3 °C, ou há dia sem dado de chuva. As temperaturas
     são arredondadas a 0,1 °C antes da comparação, então a regra usa o mesmo valor que vai para
     o log e para o banco.
   - `ok`: demais casos.
5. Loga os suspeitos e as falhas. Com mais de 20% dos municípios em falha, a run termina
   `Failed` sem gravar, e o último resultado bom do dia continua no banco.
6. Grava o dia em `coleta_municipio`, substituindo o que houver da mesma data.

### Indenização (`flows/indenizacao.py`)

Para cada apólice, nesta ordem:

| Decisão | Regra |
|---|---|
| `conferencia` | município suspeito, com falha ou sem coleta no dia: não gera indenização nem alerta |
| `indenizacao` | `chuva_30d < limite`: paga `valor_segurado × fator` |
| `alerta` | `limite ≤ chuva_30d ≤ 1,2 × limite` e previsão de 7 dias `< 5 mm` |
| `sem_gatilho` | demais casos |

A coleta usada é a do parâmetro `coleta_flow_run_id`, que a Automation preenche, ou, num
reprocessamento manual, a última gravada para a data informada em `data_ref`. O flow loga
indenizações, alertas e conferências e grava em `decisao_apolice`. Se a coleta pedida não tiver
linhas gravadas (porque falhou ou porque outra coleta do mesmo dia substituiu a gravação), o flow
falha em vez de concluir que não há nada a pagar.

## Decisões por problema

| Problema | Decisão | Por quê |
|---|---|---|
| **Não termina a tempo** | Uma task por município e por fonte com `.map()`; as consultas saem em paralelo. As chamadas ao OpenWeatherMap passam por um limite de taxa (`owm-api`: 5 vagas, 0,8 vaga devolvida por segundo) | Em paralelo, a run dura o tempo da consulta mais lenta, e não a soma de todas. Na coleta das 12:01 de 12/12, ainda sem o limite de taxa, as 40 consultas terminaram em 5 s. O gargalo passa a ser a cota do OpenWeatherMap, de 60 chamadas por minuto no plano gratuito; sem o limite, o `.map` dispararia as 400 chamadas da próxima safra de uma vez e o excesso voltaria com HTTP 429. Com o limite passam no máximo 53 chamadas no primeiro minuto e 48 por minuto depois, então 400 municípios levam pelo menos 8 min. Na prática é um pouco mais (a coleta de 20 municípios passou de 5 s para 31 s com o limite), ainda bem antes do expediente. Com um plano pago, basta ajustar dois números no `deploy.py` |
| **Um erro para tudo** | Novas tentativas automáticas em cada task de captura; a falha de um município fica registrada nele e a coleta segue; só acima de 20% de falhas a coleta inteira falha | Uma falha isolada não deve impedir a lista do dia, e uma falha geral (API fora do ar, chave inválida) não deve gerar uma lista incompleta. Na coleta de 11/12 o Open-Meteo deu timeout para Januária/MG, o retry recuperou em 10 s e a run terminou Completed |
| **Dados perdidos** | Agenda no Prefect server (06:00, America/Sao_Paulo), workers em containers com `restart: unless-stopped`, qualquer worker do pool pega a run | A coleta deixa de depender de um notebook ligado: o server agenda e qualquer worker online executa. Uma run que passa do horário sem worker fica `Late` na fila e roda quando um worker volta, com a ressalva de atrasos de dias descrita em [Limitações](#limitações-conhecidas). Em 12/12 a máquina estava desligada às 06:00; a coleta agendada rodou às 12:01, logo que a pilha subiu, e disparou a indenização do dia. O mesmo comportamento foi reproduzido parando o worker de propósito (prints `extra-run-atrasada-*`). A data de referência é sempre calculada no fuso de São Paulo, já que o container roda em UTC |
| **Pagamento indevido** | Duas fontes conferidas por município; diferença acima de 3 °C ou dia sem dado de chuva marcam o município como suspeito, e as apólices dele vão para conferência manual | O dado de uma estação com defeito diverge da outra fonte, e a apólice vai para conferência em vez de ser paga. Contar um dia sem dado como 0 mm subestimaria a chuva e poderia gerar pagamento indevido |
| **Sem prova** | Coleta e decisões gravadas no Postgres por data; cada linha guarda o `flow_run_id` que a gerou, e cada decisão guarda o `coleta_flow_run_id` da coleta que usou | Para uma contestação, uma consulta SQL mostra a decisão, os dados do município naquele dia e a run do Prefect que os coletou |
| **Chave exposta** | Chave do OpenWeatherMap num Secret Block, gravado por `criar_secret.py` a partir de variável de ambiente; lida dentro da task; erro da API sem URL; log do `httpx` fixado em WARNING | A chave não aparece no código, no repositório, nos parâmetros das runs nem nos logs (em INFO o `httpx` loga a URL com a chave). Cada pessoa usa a própria chave |

## Limitações conhecidas

- Server e Postgres são instância única. Os workers podem estar em qualquer máquina, mas se a
  máquina do scheduler cair nada roda até ela voltar, e as runs agendadas que venceram nesse
  intervalo rodam atrasadas na volta, como aconteceu com a coleta de 12/12 citada em "Dados
  perdidos". Alta disponibilidade (Postgres replicado, mais de uma réplica do server) ficou fora
  do escopo.
- Uma coleta com falha aparece como `Failed` na UI, sem aviso ativo. Para avisar alguém por e-mail
  ou Slack, seria preciso outra Automation, disparada pelos eventos `prefect.flow-run.Failed` e
  `Late` do deployment da coleta.
- O dia em que a pilha ficou fora não é recuperado. A coleta data o resultado pelo dia em que
  executa (`datetime.now` em São Paulo); se a pilha ficar fora por dias, as coletas pendentes rodam
  juntas na volta, todas com a data do retorno, e os dias perdidos ficam sem coleta e sem decisão.
  A API não devolve a temperatura "atual" de um dia passado.
- Não houve alerta real. Nas runs de 10 a 12/12 nenhuma apólice atendeu as duas condições ao
  mesmo tempo: houve apólices na faixa de chuva, mas a previsão de 7 dias passava de 5 mm em todas
  (a menor, na coleta usada em `07-auditoria-sql.png`, foi 12,4 mm), e o resumo da indenização
  registra "0 alertas". A regra está coberta pelos testes automatizados (ver [Testes](#testes)).

## Como rodar

Requisito: Docker com Docker Compose v2 (no Windows, dentro do WSL) e uma chave do
[OpenWeatherMap](https://openweathermap.org/api). Chave recém-criada pode levar algumas horas
para ativar: até lá o OpenWeatherMap responde HTTP 401 e a coleta termina `Failed`, como no
cenário de chave inválida. Portas livres: 4200 (UI do Prefect) e 5434 (Postgres).

Todos os blocos partem da pasta `atividade-03` do clone (ver o README da raiz do repositório):

```bash
git clone https://github.com/crystyanalencar/orquestracao-workflows.git
cd orquestracao-workflows/atividade-03
```

### 1. Scheduler

```bash
cd scheduler
cp .env.example .env
docker compose up -d
docker compose ps -a     # postgres e prefect-server "healthy"; prefect-init "Exited (0)"
```

UI: <http://localhost:4200>. O `prefect-init` cria o work pool `calango-agro`; o banco
`calango` nasce na primeira subida do Postgres (`init-db/`).

### 2. Workers

```bash
cd ../workers
docker compose build
```

Gravar os Secret Blocks (a chave é digitada sem aparecer na tela nem no histórico):

```bash
read -rsp "Chave do OpenWeatherMap: " OWM_API_KEY && echo && export OWM_API_KEY
export CALANGO_DB_URL=postgresql://prefect:prefect@host.docker.internal:5434/calango
docker compose run --rm -e OWM_API_KEY -e CALANGO_DB_URL worker python criar_secret.py
unset OWM_API_KEY
```

Registrar o limite de taxa, os deployments e a Automation, e subir o worker:

```bash
docker compose run --rm worker python deploy.py
docker compose up -d --build
```

O código dos flows vai dentro da imagem: depois de mudar qualquer arquivo de `workers/`,
`up -d --build` refaz a imagem (só as camadas alteradas) e recria o worker. Sem o `--build`, o
worker continua com o código antigo. O `deploy.py` também vai dentro da imagem: depois de mudar o
limite, a agenda ou a Automation, `docker compose build` antes de
`docker compose run --rm worker python deploy.py`, senão roda a versão antiga.

No work pool `calango-agro` (UI → Work Pools → Workers) o worker aparece Online. Mais workers:
`docker compose up -d --scale worker=2`. O `--scale` não fica gravado: um `up` sem ele volta a um
worker.

### 3. Executar

A coleta roda sozinha às 06:00. Para rodar agora: UI → Deployments → `coleta-diaria` → Run →
Quick run, ou

```bash
docker compose run --rm worker prefect deployment run coleta-clima/coleta-diaria
```

Ao terminar Completed, a Automation dispara `indenizacao/indenizacao` com o id da run da coleta
(`coleta_flow_run_id`). Reprocessar a indenização de um dia: Run → Custom run em `indenizacao`,
com `data_ref` (ex. `2026-12-12`) e `coleta_flow_run_id` vazio; vale a última coleta gravada
para a data.

### Worker em outra máquina

O compose dos workers aponta para o scheduler na mesma máquina (`host.docker.internal`). Em
outra máquina, trocar `PREFECT_API_URL` no `docker-compose.yaml` dos workers e o host do
`CALANGO_DB_URL` (regravar com `criar_secret.py`) pelo endereço da máquina do scheduler.

### Parar

`docker compose stop` em cada pasta para sem perder dados. `docker compose down -v` na pasta
`scheduler` apaga os bancos (runs, blocks e resultados).

## Testes

Dois arquivos de teste com dados montados à mão, que rodam dentro da imagem dos workers, sem
server, banco nem API:

- `flows/test_indenizacao.py`: a regra de decisão por apólice (`decidir()`), com as quatro
  saídas, as bordas da faixa de alerta (chuva igual ao limite e a 1,2 × o limite, previsão de
  exatamente 5 mm), a precedência da conferência manual e o valor em centavos; e a validação dos
  parâmetros que escolhem a coleta (`data_ref` e `coleta_flow_run_id` juntos, id vazio).
- `flows/test_coleta.py`: a consolidação por município (`consolidar()`), com as duas fontes
  trocadas por resultados falsos: a borda de 3 °C depois do arredondamento (25,0 contra 28,04 é
  `ok` e grava 28,0; 25,0 contra 28,06 é `suspeito`), a subtração em ponto flutuante
  (18,1 − 15,1), dia sem dado de chuva e fonte com erro virando `falha`.

Na pasta `workers` (o `--build` garante que a imagem tem o código atual):

```bash
docker compose run --rm --no-deps --build worker python -m unittest discover -s flows -v
```

## Auditoria

O resultado de cada dia fica no banco `calango`, em duas tabelas com chave pela data:

- `coleta_municipio`: por município, status, chuva de 30 dias, previsão de 7 dias, temperaturas
  das duas fontes, erro, `flow_run_id` da coleta.
- `decisao_apolice`: por apólice, decisão, valores usados, limite, indenização, motivo,
  `coleta_flow_run_id` e `flow_run_id` da indenização.

Decisões de um dia com os dados que as sustentaram, na pasta `scheduler`. As tabelas são criadas
na primeira gravação, então a consulta só funciona depois de pelo menos uma coleta concluída. A
data usada é a de hoje em São Paulo; para outro dia, troque `$(TZ=America/Sao_Paulo date +%F)`
por uma data fixa, como `2026-12-12`:

```bash
docker compose exec postgres psql -U prefect -d calango -P pager=off -c "
SELECT d.apolice, d.municipio, d.decisao, d.valor_indenizacao, d.motivo,
       c.status, c.chuva_30d_mm, c.previsao_7d_mm, c.temp_open_meteo, c.temp_owm,
       d.coleta_flow_run_id
FROM decisao_apolice d
LEFT JOIN coleta_municipio c
  ON c.data_ref = d.data_ref AND c.municipio = d.municipio AND c.uf = d.uf
 AND c.flow_run_id = d.coleta_flow_run_id
WHERE d.data_ref = '$(TZ=America/Sao_Paulo date +%F)'
ORDER BY d.apolice;"
```

O `coleta_flow_run_id` abre a run da coleta na UI (Runs → buscar pelo id), com os logs daquele
dia. O join pelo id da coleta garante que os dados mostrados são os que a decisão usou: se outra
coleta do mesmo dia substituiu a gravação depois, as colunas da coleta saem vazias. A tabela é
larga: em terminal estreito as linhas quebram.

## Cenários testados

| Cenário | Como | O que esperar |
|---|---|---|
| Coleta com sucesso | rodar `coleta-diaria` | Completed; log com suspeitos e falhas; Automation dispara `indenizacao`, que loga indenizações, alertas e conferências |
| Retry real | coleta agendada de 11/12 | timeout do Open-Meteo em Januária/MG, "Retry 1/3" em 10 s, run Completed |
| Run atrasada | `docker compose stop worker`, `docker compose run --rm worker prefect deployment run coleta-clima/coleta-diaria --start-in "1 minute"`, esperar uns 2 min, `docker compose start worker` | a run vira Late uns 20 s depois do horário e a fila aparece sem worker; ao voltar, o worker pega a run em segundos, a coleta termina Completed e a indenização dispara |
| Chave inválida | `OWM_API_KEY=invalida docker compose run --rm -e OWM_API_KEY worker python criar_secret.py` e rodar `coleta-diaria` | todas as consultas ao OWM falham depois das novas tentativas (HTTP 401, sem URL no log; a run leva uns 2 min), 100% > 20%, coleta Failed, nada gravado, indenização não dispara. Depois, regravar a chave real: `read -rsp "Chave do OpenWeatherMap: " OWM_API_KEY && echo && export OWM_API_KEY`, `docker compose run --rm -e OWM_API_KEY worker python criar_secret.py`, `unset OWM_API_KEY` |
| Regras de decisão e de consolidação | testes automatizados (ver [Testes](#testes)) | 17 testes ok |
| Execução avulsa | `docker compose run --rm worker python flows/coleta.py` | coleta roda e grava, mas não dispara a indenização (a Automation só escuta o deployment) |

## Evidências

Prints em [`docs/evidencias/`](docs/evidencias/), reunidos em [`evidencias.pdf`](evidencias.pdf).
Todos são do mesmo server, entre 10 e 12/12/2026.

| Pedido do enunciado | Arquivos | O que mostra |
|---|---|---|
| Serviços em execução e work pool com worker Online | `01-servicos.png`, `01-work-pool.png` | containers do server, do Postgres e do worker em execução; worker Online no pool `calango-agro`. Os Offline são instâncias anteriores do mesmo worker: o Prefect registra um worker novo a cada vez que o processo do worker inicia (recriar ou reiniciar o container) |
| Secret Block com valor mascarado | `02-secret-mascarado.png` | bloco `owm-api-key` com o valor `********`. O `sk-1234567890` do trecho de código é o exemplo genérico que a UI mostra em todo bloco Secret, não a chave |
| Agendamento 06:00 em America/Sao_Paulo | `03-agendamento.png` | agenda da `coleta-diaria`: cron `0 6 * * *` com timezone America/Sao_Paulo |
| Coleta com tasks em paralelo e log de suspeitos e falhas | `04-coleta-paralela.png`, `04-coleta-log.png` | run `tested-kingfisher`: as tasks de captura começando juntas e sobrepostas no tempo (as do OpenWeatherMap começam todas no mesmo segundo e terminam em degraus: cada chamada espera uma vaga do limite de taxa dentro da task) e o log com os 8 municípios suspeitos e o resumo "12 ok, 8 suspeitos, 0 falhas" |
| Automation e indenização disparada, com indenizações e alertas no log | `05-automation.png`, `05-automation-gatilho.png`, `05-automation-parametros.png`, `05-indenizacao-parametros.png`, `05-indenizacao-log-1.png`, `05-indenizacao-log-2.png` | Automation `dispara-indenizacao`: gatilho `prefect.flow-run.Completed` restrito ao deployment da coleta (`match_related`), parâmetro `coleta_flow_run_id` pelo template `{{ flow_run.id }}`; run `woodoo-dormouse`, disparada por ela, com `coleta_flow_run_id` igual ao id da `tested-kingfisher`, 3 indenizações (R$ 82.250,00), 16 apólices em conferência e o resumo do dia ("0 alertas": ver [Limitações](#limitações-conhecidas)) |
| Coleta com falha que não disparou a indenização | `06-coleta-falha.png`, `06-coleta-falha-log-1.png`, `06-coleta-falha-log-2.png`, `06-runs-sem-indenizacao.png` | run `cherry-axolotl` com chave inválida: HTTP 401 por município sem URL nem chave no log, 20 de 20 em falha, run Failed; na lista de runs, nenhuma indenização depois dela |
| Resultado gravado de um dia | `07-auditoria-sql.png` | consulta da seção [Auditoria](#auditoria) para 12/12: decisão de cada apólice com os dados do município e o id da coleta que a sustentou (`tested-kingfisher`, o mesmo nas 40 linhas) |
| Limite de taxa do OpenWeatherMap (extra) | `08-limite-owm.png` | limite global `owm-api`: 5 vagas, 0,8 por segundo |
| Run atrasada (extra) | `extra-run-atrasada-sem-worker.png`, `extra-run-atrasada-worker-pega.png` | run Late com a fila sem worker; a mesma run em execução assim que o worker volta |
| Regra de alerta (extra) | `extra-teste-regra-alerta.png` | saída dos testes automatizados (17 ok), com dados de teste: alerta e suas bordas, consolidação e arredondamento |
| Retry real (extra) | `retry-open-meteo-januaria.png` | timeout do Open-Meteo em Januária/MG recuperado pelo retry na coleta agendada de 11/12 |

## Estrutura

```
atividade-03/
  scheduler/
    docker-compose.yaml   Postgres 16 + Prefect server 3.7.6 + init do work pool
    .env.example          credenciais do Postgres (copiar para .env)
    init-db/              cria o banco calango na primeira subida
  workers/
    Dockerfile            imagem do worker com o código dos flows
    docker-compose.yaml   worker do pool calango-agro
    requirements.txt      dependências além da imagem base
    carteira.csv          40 apólices em 20 municípios
    criar_secret.py       grava os Secret Blocks a partir de variáveis de ambiente
    deploy.py             limite de taxa, deployments (agenda) e Automation coleta -> indenização
    flows/
      coleta.py           flow coleta-clima
      indenizacao.py      flow indenizacao
      banco.py            tabelas e gravação no banco calango
      test_indenizacao.py testes da regra de decisão e dos parâmetros da indenização
      test_coleta.py      testes da consolidação por município (borda de 3 °C, falha)
  docs/
    decisoes.md           raciocínio das escolhas, inclusive o descartado
    evidencias/           prints da execução
  evidencias.pdf          prints reunidos para a entrega
```

As credenciais do Postgres (`prefect/prefect`) são só para desenvolvimento local.
