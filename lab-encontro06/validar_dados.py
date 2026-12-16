"""
Passo 6 — Validar os dados ANTES de treinar, com Pandera.

Um schema descreve como os dados devem ser. Se não forem, a validação
levanta um erro e o treino não acontece.
"""
import mlflow
import pandas as pd
import pandera.pandas as pa
from sklearn.datasets import load_wine

# ── 1. O schema: tipo e faixa válida de 4 colunas ──
schema = pa.DataFrameSchema({
    "alcohol":           pa.Column(float, pa.Check.in_range(8.0, 16.0)),
    "malic_acid":        pa.Column(float, pa.Check.ge(0.0)),
    "ash":               pa.Column(float, pa.Check.ge(0.0)),
    "alcalinity_of_ash": pa.Column(float, pa.Check.in_range(0.0, 50.0)),
})

wine = load_wine()
df = pd.DataFrame(wine.data, columns=wine.feature_names)[list(schema.columns)]
print(f"Dataset: {df.shape[0]} linhas, {df.shape[1]} colunas")

mlflow.set_tracking_uri("http://127.0.0.1:5000")
mlflow.set_experiment("wine-classification")

# ── 2. Dados corretos: a validação passa ──
with mlflow.start_run(run_name="data-validation"):
    schema.validate(df)
    mlflow.log_param("data_validation", "passed")
    mlflow.log_metric("n_rows", len(df))
    print("✓ Dados válidos: todos os checks passaram")

# ── 3. Dados com um erro proposital: a validação recusa ──
df_ruim = df.copy()
df_ruim.loc[0, "alcohol"] = 99.0          # fora da faixa 8–16

with mlflow.start_run(run_name="data-validation-failed"):
    try:
        schema.validate(df_ruim)
    except pa.errors.SchemaError as erro:
        mlflow.log_param("data_validation", "failed")
        print("✗ Schema rejeitou os dados (esperado):")
        print(f"  {str(erro).splitlines()[0]}")
