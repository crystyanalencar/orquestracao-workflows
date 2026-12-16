# Lab Encontro 06: MLflow e Prefect

Execução do laboratório do Encontro 06 (atividade extra): rastrear, comparar, versionar e servir
modelos de Machine Learning com o MLflow 3.18.1 e, no fim, colocar o treino sob orquestração do
Prefect 3.7.6, com um *quality gate* que decide se o modelo novo vira o `@champion`.

Dataset: Wine do scikit-learn (178 vinhos, 13 medidas químicas, 3 produtores), que já vem com a
biblioteca. Os scripts são os do material do laboratório; o ambiente foi um servidor Linux
(Ubuntu, Python 3.12.3) acessado por SSH.

## O que cada arquivo faz

| Arquivo | O que faz |
|---|---|
| `pipeline_ml.py` | Treina LogisticRegression, RandomForest e GradientBoosting num run pai `pipeline` com um run filho por modelo, registrando parâmetros, métricas e o modelo |
| `registrar_modelo.py` | Busca no servidor o run com maior accuracy, registra no Model Registry como `wine-classifier` e aponta o alias `@champion` |
| `validar_dados.py` | Valida o dataset com um schema Pandera, uma vez com os dados corretos e outra com `alcohol = 99` |
| `autolog_demo.py` | Treina com `mlflow.sklearn.autolog()`, para comparar com o registro manual |
| `MLproject`, `python_env.yaml` | Empacotam o projeto para rodar com `mlflow run` e parâmetros `-P` |
| `exemplo.json` | Um vinho para testar a API do modelo servido |
| `flow_treino.py` | Flow `treino-wine` do Prefect: carrega, valida, treina os 3 modelos em paralelo (`.map`) e só promove se a melhor accuracy atingir o limiar |

## Como rodar

Requisito: Python 3.12 com `venv`. Três terminais, todos na pasta do lab e com o mesmo `.venv`
ativo. Portas: 5000 (MLflow), 5001 (modelo servido) e 4200 (Prefect).

```bash
git clone https://github.com/crystyanalencar/orquestracao-workflows.git
cd orquestracao-workflows/lab-encontro06
python3 -m venv .venv
echo 'export PREFECT_HOME="$VIRTUAL_ENV/../prefect_home"' >> .venv/bin/activate
source .venv/bin/activate
pip install -r requirements.txt

# Terminal 1
mlflow server --host 127.0.0.1 --port 5000 --backend-store-uri sqlite:///mlflow.db

# Terminal 2
python pipeline_ml.py
python registrar_modelo.py
python validar_dados.py
python autolog_demo.py
export MLFLOW_TRACKING_URI=http://127.0.0.1:5000
mlflow run . -P n_estimators=200 -P max_depth=8 --experiment-name wine-classification --env-manager local

# Terminal 3: API do @champion (testar no Terminal 2, depois Ctrl+C)
export MLFLOW_TRACKING_URI=http://127.0.0.1:5000
mlflow models serve -m "models:/wine-classifier@champion" --port 5001 --env-manager local
curl -X POST http://127.0.0.1:5001/invocations -H "Content-Type: application/json" -d @exemplo.json

# Terminal 3: Prefect server; depois o flow no Terminal 2
prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api
prefect server start
python flow_treino.py
python flow_treino.py --limiar 1.01
```

`mlflow.db`, `mlartifacts/` e `prefect_home/` ficam fora do git (`.gitignore`): são gerados na
execução.

## Resultados

| Etapa | Resultado |
|---|---|
| Tracking | LogisticRegression e RandomForest com accuracy 1.000; GradientBoosting com 0.944 |
| Registry | RandomForest registrado como `wine-classifier` versão 1, alias `@champion` |
| Validação | Dados corretos passaram; `alcohol = 99` foi recusado (`in_range(8.0, 16.0)`) |
| Autolog | `RF-autolog` com todos os hiperparâmetros do RandomForest e métricas de treino extras, contra 3 parâmetros no registro manual |
| MLflow Projects | Novo `pipeline` com `n_estimators=200` e `max_depth=8` vindos do `-P` |
| Serving | `{"predictions": [0]}`, a classe real do vinho de `exemplo.json` |
| Prefect + gate | 3 treinos em paralelo; melhor foi a LogisticRegression (1.000). Limiar 0.95: APROVADO, versão 2 vira `@champion`. Limiar 1.01: REPROVADO, `@champion` fica na versão 2 |

## Evidências

Todas as saídas da execução estão em [`docs/evidencias.pdf`](docs/evidencias.pdf): uma página por
etapa, com a saída do terminal ou a tela do MLflow e do Prefect (servidor no ar, treino com
tracking, comparação dos runs, registro com `@champion`, validação, autolog, `mlflow run`, API
servindo o modelo e o flow aprovando e reprovando a promoção).
