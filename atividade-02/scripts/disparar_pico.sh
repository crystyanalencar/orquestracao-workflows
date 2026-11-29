#!/usr/bin/env bash
# Dispara N DAG runs de marketplace_captura ao mesmo tempo (o pico de carga).
# Uso: disparar_pico.sh [N=5] [ATRASO=20]
# Variaveis: AIRFLOW_URL (http://localhost:8080), AIRFLOW_USUARIO/AIRFLOW_SENHA (airflow/airflow).
# Nao despausa a DAG: despausar e um passo explicito da evidencia.
set -euo pipefail

N="${1:-5}"
ATRASO="${2:-20}"
URL="${AIRFLOW_URL:-http://localhost:8080}"
CRED="${AIRFLOW_USUARIO:-airflow}:${AIRFLOW_SENHA:-airflow}"
DAG="marketplace_captura"

[[ "$N" =~ ^[0-9]+$ ]] && (( N >= 1 )) || { echo "N invalido: $N (inteiro >= 1)" >&2; exit 1; }
[[ "$ATRASO" =~ ^[0-9]+$ ]] && (( ATRASO <= 60 )) || { echo "ATRASO invalido: $ATRASO (0 a 60: com a busca na API, cabe nos 120 s de desligamento a quente)" >&2; exit 1; }

pausada=$(curl -fsS -u "$CRED" "$URL/api/v1/dags/$DAG" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("is_paused"))' 2>/dev/null || echo "?")
if [[ "$pausada" == "True" ]]; then
  echo "AVISO: a DAG $DAG esta pausada; os runs ficarao em 'queued' ate despausar." >&2
elif [[ "$pausada" == "?" ]]; then
  echo "AVISO: nao consegui consultar a DAG em $URL (API fora do ar ou credencial errada)." >&2
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
epoch=$(date +%s)

for i in $(seq 1 "$N"); do
  curl -s -o "$tmp/$i.json" -w '%{http_code}' -u "$CRED" -X POST "$URL/api/v1/dags/$DAG/dagRuns" \
    -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"pico-$i-$epoch\",\"conf\":{\"atraso_segundos\":$ATRASO}}" > "$tmp/$i.http" &
done
wait

falhas=0
for i in $(seq 1 "$N"); do
  codigo=$(cat "$tmp/$i.http" 2>/dev/null || echo 000)
  if [[ "$codigo" != "200" ]]; then
    echo "pico-$i-$epoch: HTTP $codigo $(cat "$tmp/$i.json" 2>/dev/null)" >&2
    falhas=$((falhas + 1))
    continue
  fi
  python3 -c 'import sys,json; d=json.load(open(sys.argv[1])); print(d["dag_run_id"], d["execution_date"], d["state"])' "$tmp/$i.json"
done

(( falhas == 0 )) || { echo "$falhas de $N disparos falharam" >&2; exit 1; }
