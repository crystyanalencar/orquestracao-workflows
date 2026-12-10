FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/prefect

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY carteira.csv .
# Scripts de operação, rodados com "docker compose run" (secret, deploy).
COPY *.py ./
COPY flows/ ./flows/

CMD ["prefect", "worker", "start", "--pool", "calango-agro"]
