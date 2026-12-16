"""
Passo 7 — Autolog: o MLflow registra sozinho parâmetros, métricas e o modelo.
"""
import mlflow
import mlflow.sklearn
from sklearn.datasets import load_wine
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split

mlflow.set_tracking_uri("http://127.0.0.1:5000")
mlflow.set_experiment("wine-classification")

wine = load_wine()
X_train, X_test, y_train, y_test = train_test_split(
    wine.data, wine.target, test_size=0.2, random_state=42
)

# autolog() é uma CHAMADA DE FUNÇÃO (não um decorador) e vem ANTES do fit()
mlflow.sklearn.autolog()

with mlflow.start_run(run_name="RF-autolog"):
    model = RandomForestClassifier(n_estimators=100, max_depth=5, random_state=42)
    model.fit(X_train, y_train)
    model.score(X_test, y_test)      # o autolog também registra a métrica de teste

print("Run 'RF-autolog' concluído. Compare com o run 'RandomForest' na interface.")
