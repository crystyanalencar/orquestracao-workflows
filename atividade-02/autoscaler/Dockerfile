# Autoscaler dos workers: Python + cliente Docker (com o plugin compose v2).
# Imagem mínima: só a biblioteca padrão e psycopg2 (leitura do banco de metadados).
FROM docker:27.3.1-cli

# tzdata: com TZ=America/Sao_Paulo (no compose), o horário do CSV bate com a UI do Airflow.
RUN apk add --no-cache python3 py3-psycopg2 tzdata

WORKDIR /app
COPY regra.py autoscaler.py ./

# -u: saída sem buffer, para o "docker logs" mostrar cada ciclo na hora.
CMD ["python3", "-u", "autoscaler.py"]
