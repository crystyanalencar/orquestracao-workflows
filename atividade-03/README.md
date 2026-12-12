# Atividade 03: monitoramento climático da Calango Agro com Prefect

Pipeline em Prefect 3.7.6 que substitui o script do notebook do analista. Todo dia às 06:00
(America/Sao_Paulo) a **coleta** consulta, para cada município da carteira, a chuva dos 30 dias
anteriores e a prevista para 7 dias (Open-Meteo) e a temperatura atual em duas fontes
(Open-Meteo e OpenWeatherMap), confere uma com a outra e grava o resultado do dia no Postgres.
Quando a coleta termina com sucesso, uma Automation dispara a **indenização**, que lê a coleta
gravada e decide cada apólice: indenização, alerta, conferência manual ou sem gatilho.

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
    AU -- "data_ref" --> I["indenizacao<br/>deployment indenizacao"]
    C -- "Failed" --> X["nada dispara"]
```

- **Dois projetos Docker Compose**, como no laboratório: o scheduler orquestra e não executa
  flows; os workers executam e não agendam. Podem rodar em máquinas diferentes.
- **O código dos flows vai dentro da imagem dos workers** (`Dockerfile`). O work pool é do tipo
  `process`: o worker roda a run no próprio container, que já tem o código.
- **Entre os flows trafega só a data.** A coleta grava no banco `calango`; a indenização recebe a
  data de referência pela Automation e lê o resto do banco. Os dois não se chamam.
- **Resultado no Postgres, banco `calango`**, separado do banco de metadados do Prefect:
  acessível a qualquer worker (volume Docker só serviria na mesma máquina), auditoria vira
  consulta SQL e não entra serviço novo. As Variables do Prefect (limite de 5.000 caracteres)
  não carregam dados.

### Coleta (`flows/coleta.py`)

1. Lê os municípios **únicos** da carteira: cada um é consultado uma vez, mesmo com várias
   apólices.
2. `buscar_open_meteo.map(...)` e `buscar_owm.map(...)`: uma task por município e por fonte,
   em paralelo, com `retries=3`, espera de 10, 30 e 60 s e variação aleatória.
3. Status por município:
   - `falha`: alguma fonte falhou depois das novas tentativas. Sem as duas não há conferência.
   - `suspeito`: temperaturas diferem mais de 3 °C, ou há dia sem dado de chuva.
   - `ok`: demais casos.
4. Loga os suspeitos e as falhas. Mais de 20% dos municípios em falha: a run termina `Failed`
   e não grava nada (o último resultado bom do dia é preservado).
5. Grava o dia em `coleta_municipio`, substituindo o que houver da mesma data.

### Indenização (`flows/indenizacao.py`)

Para cada apólice, nesta ordem:

| Decisão | Regra |
|---|---|
| `conferencia` | município suspeito, com falha ou sem coleta no dia: não gera indenização nem alerta |
| `indenizacao` | `chuva_30d < limite`: paga `valor_segurado × fator` |
| `alerta` | `limite ≤ chuva_30d ≤ 1,2 × limite` e previsão de 7 dias `< 5 mm` |
| `sem_gatilho` | demais casos |

Loga indenizações, alertas e conferências e grava em `decisao_apolice`. Sem coleta gravada para
a data, falha em vez de decidir "nada a pagar".

## Decisões por problema

| Problema | Decisão | Por quê |
|---|---|---|
| **Não termina a tempo** | Uma task por município e por fonte com `.map()`; as consultas saem em paralelo | A run leva o tempo da consulta mais lenta, não a soma. Na coleta agendada de 11/12, 39 das 40 consultas levaram 1 a 2 s e a run inteira 27 s, puxada pela única que precisou de retry. Crescer para 400 municípios aumenta o número de tasks, não o código |
| **Um erro para tudo** | Novas tentativas automáticas em cada task de captura; a falha de um município fica registrada nele e a coleta segue; só acima de 20% de falhas a coleta inteira falha | Falha pontual não pode tirar a lista de ninguém; falha geral (API fora, chave inválida) não pode gerar uma lista pela metade. Na coleta de 11/12 o Open-Meteo deu timeout para Januária/MG; o retry recuperou em 10 s e a run terminou Completed |
| **Dados perdidos** | Agenda no Prefect server (06:00, America/Sao_Paulo), workers em containers com `restart: unless-stopped`, qualquer worker do pool pega a run | A coleta não depende de um notebook ligado: quem agenda é o server, quem executa é qualquer worker online. Data de referência sempre no fuso de São Paulo (o container roda em UTC) |
| **Pagamento indevido** | Duas fontes conferidas por município; diferença acima de 3 °C ou dia sem dado de chuva marcam o município como suspeito, e as apólices dele vão para conferência manual | Uma estação com defeito não paga sozinha. Somar dia sem dado como 0 mm subestimaria a chuva e pagaria indevido |
| **Sem prova** | Coleta e decisões gravadas no Postgres por data; cada linha guarda o `flow_run_id` que a gerou, e cada decisão guarda o `coleta_flow_run_id` da coleta que usou | Para uma contestação, uma consulta SQL mostra a decisão, os dados do município naquele dia e a run do Prefect que os coletou |
| **Chave exposta** | Chave do OpenWeatherMap num Secret Block, gravado por `criar_secret.py` a partir de variável de ambiente; lida dentro da task; erro da API sem URL; log do `httpx` fixado em WARNING | A chave não aparece no código, no repositório, nos parâmetros das runs nem nos logs (em INFO o `httpx` loga a URL com a chave). Cada pessoa usa a própria chave |

## Como rodar

Requisito: Docker com Docker Compose v2 (no Windows, dentro do WSL) e uma chave do
[OpenWeatherMap](https://openweathermap.org/api). Portas livres: 4200 (UI do Prefect) e 5434
(Postgres).

### 1. Scheduler

```bash
git clone https://github.com/crystyanalencar/orquestracao-workflows.git
cd orquestracao-workflows/atividade-03/scheduler
cp .env.example .env
docker compose up -d
docker compose ps        # postgres e prefect-server "healthy"; prefect-init sai com 0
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
read -rs OWM_API_KEY && export OWM_API_KEY
export CALANGO_DB_URL=postgresql://prefect:prefect@host.docker.internal:5434/calango
docker compose run --rm -e OWM_API_KEY -e CALANGO_DB_URL worker python criar_secret.py
```

Registrar os deployments e a Automation, e subir o worker:

```bash
docker compose run --rm worker python deploy.py
docker compose up -d
```

No work pool `calango-agro` (UI → Work Pools) o worker aparece Online. Mais workers:
`docker compose up -d --scale worker=2`.

### 3. Executar

A coleta roda sozinha às 06:00. Para rodar agora: UI → Deployments → `coleta-diaria` → Run →
Quick run, ou

```bash
docker compose run --rm worker prefect deployment run coleta-clima/coleta-diaria
```

Ao terminar Completed, a Automation dispara `indenizacao/indenizacao` com a data da coleta.
Reprocessar a indenização de um dia: Run → Custom run em `indenizacao`, com `data_ref`
(ex. `2026-12-11`).

### Worker em outra máquina

O compose dos workers aponta para o scheduler na mesma máquina (`host.docker.internal`). Em
outra máquina, trocar `PREFECT_API_URL` no `docker-compose.yaml` dos workers e o host do
`CALANGO_DB_URL` (regravar com `criar_secret.py`) pelo endereço da máquina do scheduler.

### Parar

`docker compose stop` em cada pasta para sem perder dados. `docker compose down -v` na pasta
`scheduler` apaga os bancos (runs, blocks e resultados).

## Auditoria

O resultado de cada dia fica no banco `calango`, em duas tabelas com chave pela data:

- `coleta_municipio`: por município, status, chuva de 30 dias, previsão de 7 dias, temperaturas
  das duas fontes, erro, `flow_run_id` da coleta.
- `decisao_apolice`: por apólice, decisão, valores usados, limite, indenização, motivo,
  `coleta_flow_run_id` e `flow_run_id` da indenização.

Decisões de um dia com os dados que as sustentaram (na pasta `scheduler`):

```bash
docker compose exec postgres psql -U prefect -d calango -c "
SELECT d.apolice, d.municipio, d.decisao, d.valor_indenizacao, d.motivo,
       c.status, c.chuva_30d_mm, c.previsao_7d_mm, c.temp_open_meteo, c.temp_owm,
       d.coleta_flow_run_id
FROM decisao_apolice d
LEFT JOIN coleta_municipio c
  ON c.data_ref = d.data_ref AND c.municipio = d.municipio AND c.uf = d.uf
WHERE d.data_ref = '2026-12-11'
ORDER BY d.apolice;"
```

O `coleta_flow_run_id` abre a run da coleta na UI (Runs → buscar pelo id), com os logs daquele
dia.

## Cenários testados

| Cenário | Como | O que esperar |
|---|---|---|
| Coleta com sucesso | rodar `coleta-diaria` | Completed; log com suspeitos e falhas; Automation dispara `indenizacao`, que loga indenizações e alertas |
| Retry real | coleta agendada de 11/12 | timeout do Open-Meteo em Januária/MG, "Retry 1/3" em 10 s, run Completed |
| Chave inválida | `OWM_API_KEY=invalida docker compose run --rm -e OWM_API_KEY worker python criar_secret.py` e rodar `coleta-diaria` | todas as consultas ao OWM falham depois das novas tentativas (HTTP 401, sem URL no log; a run leva uns 2 min), 100% > 20%, coleta Failed, nada gravado, indenização não dispara. Depois, regravar a chave real |
| Execução avulsa | `docker compose run --rm worker python flows/coleta.py` | coleta roda e grava, mas não dispara a indenização (a Automation só escuta o deployment) |

## Evidências

Prints em [`docs/evidencias/`](docs/evidencias/), reunidos em [`evidencias.pdf`](evidencias.pdf):

| Pedido do enunciado | Arquivo |
|---|---|
| Serviços em execução e work pool com worker Online | `01-servicos-e-work-pool.png` |
| Secret Block com valor mascarado | `02-secret-mascarado.png` |
| Agendamento 06:00 em America/Sao_Paulo | `03-agendamento.png` |
| Coleta com tasks em paralelo e log de suspeitos e falhas | `04-coleta-paralela.png`, `04-coleta-log.png` |
| Automation e indenização disparada, com indenizações e alertas no log | `05-automation.png`, `05-indenizacao-log.png` |
| Coleta com falha que não disparou a indenização | `06-coleta-falha.png` |
| Resultado gravado de um dia | `07-auditoria-sql.png` |
| Retry real (extra) | `retry-open-meteo-januaria.png` |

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
    deploy.py             deployments (agenda) e Automation coleta -> indenização
    flows/
      coleta.py           flow coleta-clima
      indenizacao.py      flow indenizacao
      banco.py            tabelas e gravação no banco calango
  docs/evidencias/        prints da execução
  evidencias.pdf          prints reunidos para a entrega
```

As credenciais do Postgres (`prefect/prefect`) são só para desenvolvimento local.
