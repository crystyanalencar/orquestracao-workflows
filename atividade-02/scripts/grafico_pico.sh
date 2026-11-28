#!/usr/bin/env bash
# Gera o PNG de autoscaling num container python:3.12-slim (sem instalar nada no host).
# Uso: grafico_pico.sh [csv=autoscaler/saida/autoscaler.csv] [png=autoscaler/saida/autoscaling.png]
# Caminhos relativos a atividade-02/ (a pasta pai deste script).
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CSV="${1:-autoscaler/saida/autoscaler.csv}"
PNG="${2:-autoscaler/saida/autoscaling.png}"

docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e PIP_ROOT_USER_ACTION=ignore \
  -e PYTHONPATH=/tmp/pylib -v "$RAIZ":/w -w /w python:3.12-slim \
  sh -c 'pip install -q --disable-pip-version-check --target /tmp/pylib matplotlib >/dev/null && python scripts/grafico_pico.py "$0" "$1"' "$CSV" "$PNG"
echo "grafico gerado: $PNG"
