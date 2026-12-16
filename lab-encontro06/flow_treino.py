"""
Passo 10 — Prefect + MLflow: o Prefect orquestra, o MLflow rastreia e versiona.

    carregar_dados → validar_dados → treinar (.map, 3 modelos em paralelo) → promover

O promover só move o alias @champion se o melhor modelo atingir o limiar
de accuracy (quality gate). Abaixo do limiar, nada é registrado.

Uso:
    python flow_treino.py                 # limiar padrão: 0.95
    python flow_treino.py --limiar 1.01   # força a reprovação
"""
import argparse

import mlflow
import mlflow.sklearn
import pandera.pandas as pa
from mlflow import MlflowClient
from prefect import flow, task, unmapped
from sklearn.datasets import load_wine
from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split

MLFLOW_URI = "http://127.0.0.1:5000"
EXPERIMENTO = "wine-prefect"
NOME_MODELO = "wine-classifier"

MODELOS = {
    "LogisticRegression": (LogisticRegression, {"max_iter": 10000, "random_state": 42}),
    "RandomForest": (RandomForestClassifier,
                     {"n_estimators": 100, "max_depth": 5, "random_state": 42}),
    "GradientBoosting": (GradientBoostingClassifier,
                         {"n_estimators": 100, "learning_rate": 0.1, "random_state": 42}),
}

SCHEMA = pa.DataFrameSchema({
    "alcohol":           pa.Column(float, pa.Check.in_range(8.0, 16.0)),
    "malic_acid":        pa.Column(float, pa.Check.ge(0.0)),
    "ash":               pa.Column(float, pa.Check.ge(0.0)),
    "alcalinity_of_ash": pa.Column(float, pa.Check.in_range(0.0, 50.0)),
})


@task
def carregar_dados():
    df = load_wine(as_frame=True).frame          # 13 medidas + coluna "target"
    print(f"Carregados {len(df)} vinhos")
    return df


@task
def validar_dados(df):
    SCHEMA.validate(df)                          # erro aqui = flow Failed, sem treino
    print("Dados válidos")
    return df


@task
def treinar(nome, df):
    X = df.drop(columns="target")
    y = df["target"]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )
    classe, params = MODELOS[nome]

    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment(EXPERIMENTO)
    with mlflow.start_run(run_name=nome) as run:
        mlflow.log_params(params)
        model = classe(**params).fit(X_train, y_train)
        acc = accuracy_score(y_test, model.predict(X_test))
        mlflow.log_metric("accuracy", acc)
        mlflow.sklearn.log_model(model, name="model", serialization_format="cloudpickle")

    print(f"{nome}: accuracy={acc:.3f}")
    return {"nome": nome, "run_id": run.info.run_id, "accuracy": acc}


@task
def promover(resultados, limiar):
    melhor = max(resultados, key=lambda r: r["accuracy"])
    print(f"Melhor: {melhor['nome']} (accuracy={melhor['accuracy']:.3f}) | limiar={limiar}")

    if melhor["accuracy"] < limiar:
        print("REPROVADO: abaixo do limiar. O @champion continua onde estava.")
        return None

    mlflow.set_tracking_uri(MLFLOW_URI)
    versao = mlflow.register_model(f"runs:/{melhor['run_id']}/model", NOME_MODELO)
    MlflowClient().set_registered_model_alias(NOME_MODELO, "champion", versao.version)
    print(f"APROVADO: {NOME_MODELO} versão {versao.version} agora é o @champion")
    return versao.version


@flow(name="treino-wine", log_prints=True)
def treino_wine(limiar: float = 0.95):
    df = carregar_dados()
    df = validar_dados(df)
    # 3 treinos em paralelo; .result() espera todos e, se algum falhar, o flow falha
    resultados = treinar.map(list(MODELOS), unmapped(df)).result()
    return promover(resultados, limiar)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--limiar", type=float, default=0.95)
    treino_wine(limiar=parser.parse_args().limiar)
