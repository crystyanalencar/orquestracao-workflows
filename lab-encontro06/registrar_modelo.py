"""
Passo 5 — Escolher o melhor run e registrá-lo no Model Registry com o alias @champion.
"""
import mlflow
from mlflow import MlflowClient

mlflow.set_tracking_uri("http://127.0.0.1:5000")

NOME_MODELO = "wine-classifier"

# ── 1. Buscar o melhor run no servidor (não numa lista local) ──
runs = mlflow.search_runs(
    experiment_names=["wine-classification"],
    filter_string="metrics.accuracy > 0",
    order_by=["metrics.accuracy DESC"],
)
melhor = runs.iloc[0]
run_id = melhor["run_id"]
print(f"Melhor run: {melhor['tags.mlflow.runName']}")
print(f"  accuracy : {melhor['metrics.accuracy']:.3f}")
print(f"  run_id   : {run_id}")

# ── 2. Registrar: cria (ou ganha uma versão nova) o modelo "wine-classifier" ──
versao = mlflow.register_model(model_uri=f"runs:/{run_id}/model", name=NOME_MODELO)
print(f"\nRegistrado '{NOME_MODELO}' versão {versao.version}")

# ── 3. Alias @champion: um apelido que aponta para uma versão ──
client = MlflowClient()
client.set_registered_model_alias(NOME_MODELO, "champion", versao.version)
print(f"Alias @champion -> versão {versao.version}")
print(f"\nPara carregar em qualquer lugar: models:/{NOME_MODELO}@champion")
