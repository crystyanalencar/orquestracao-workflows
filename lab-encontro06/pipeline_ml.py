"""
Passo 3 — Treinar 3 modelos e registrar tudo no MLflow Tracking.

Cada execução vira um run "pipeline" e cada modelo, um run filho (nested), com:
  - parâmetros (hiperparâmetros)  → log_param
  - métricas (accuracy, f1)       → log_metric
  - o modelo treinado             → log_model
"""
import argparse

import mlflow
import mlflow.sklearn
from sklearn.datasets import load_wine
from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split

# ── 0. Parâmetros de linha de comando (usados no Passo 8, MLflow Projects) ──
parser = argparse.ArgumentParser()
parser.add_argument("--n_estimators", type=int, default=100)
parser.add_argument("--max_depth", type=int, default=5)
args = parser.parse_args()

# ── 1. Onde gravar: o servidor MLflow do Terminal 1 ──
mlflow.set_tracking_uri("http://127.0.0.1:5000")
mlflow.set_experiment("wine-classification")

# ── 2. Dados: 178 vinhos, 13 medidas químicas, 3 classes ──
wine = load_wine()
X_train, X_test, y_train, y_test = train_test_split(
    wine.data, wine.target, test_size=0.2, random_state=42
)
print(f"Treino: {X_train.shape[0]} amostras | Teste: {X_test.shape[0]} amostras")

# ── 3. Os 3 modelos a comparar ──
modelos = {
    "LogisticRegression": (LogisticRegression,
                           {"max_iter": 10000, "random_state": 42}),
    "RandomForest": (RandomForestClassifier,
                     {"n_estimators": args.n_estimators, "max_depth": args.max_depth,
                      "random_state": 42}),
    "GradientBoosting": (GradientBoostingClassifier,
                         {"n_estimators": 100, "learning_rate": 0.1, "random_state": 42}),
}

# ── 4. Um run "pai" para a execução e um run "filho" (nested) por modelo ──
# Com "mlflow run" (Passo 8), o run que o MLflow Projects cria vira o pai.
with mlflow.start_run(run_name="pipeline"):
    mlflow.log_params(vars(args))            # os parâmetros da execução ficam no pai

    for nome, (classe, params) in modelos.items():
        print(f"\nTreinando {nome}...")
        with mlflow.start_run(run_name=nome, nested=True) as run:
            mlflow.log_params(params)

            model = classe(**params)
            model.fit(X_train, y_train)

            y_pred = model.predict(X_test)
            acc = accuracy_score(y_test, y_pred)
            f1 = f1_score(y_test, y_pred, average="weighted")
            mlflow.log_metric("accuracy", acc)
            mlflow.log_metric("f1_score", f1)

            # cloudpickle: o padrão do MLflow 3.18 (skops) recusa as árvores do RandomForest
            mlflow.sklearn.log_model(model, name="model", serialization_format="cloudpickle")

        print(f"  accuracy={acc:.3f} | f1={f1:.3f} | run_id={run.info.run_id}")

print("\nTreino concluído. Veja os runs em http://127.0.0.1:5000")
