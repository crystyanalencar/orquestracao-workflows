"""
flows/coleta.py — passo 3: flow mínimo da coleta.

Um município fixo, só Open-Meteo. Prova a cadeia imagem -> container -> API
do scheduler antes de crescer para a carteira inteira.
"""
import httpx
from prefect import flow, task

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
DIAS_PASSADOS = 30   # chuva acumulada: 30 dias ANTERIORES a hoje
DIAS_PREVISAO = 7    # hoje + 6 dias


@task(retries=3, retry_delay_seconds=10, log_prints=True)
def buscar_open_meteo(municipio: dict) -> dict:
    params = {
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
        "past_days": DIAS_PASSADOS,
        "forecast_days": DIAS_PREVISAO,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "timezone": "America/Sao_Paulo",
    }
    resp = httpx.get(OPEN_METEO_URL, params=params, timeout=15)
    if resp.status_code != 200:
        # Erro sem a URL: no OpenWeatherMap a URL carrega a chave.
        raise RuntimeError(
            f"Open-Meteo respondeu HTTP {resp.status_code} para {municipio['municipio']}"
        )

    dados = resp.json()
    datas = dados["daily"]["time"]
    chuva = dados["daily"]["precipitation_sum"]
    passado, previsao = chuva[:DIAS_PASSADOS], chuva[DIAS_PASSADOS:]

    print(f"{len(datas)} dias: passado {datas[0]}..{datas[DIAS_PASSADOS - 1]}, "
          f"previsão {datas[DIAS_PASSADOS]}..{datas[-1]}")

    return {
        "municipio": municipio["municipio"],
        "chuva_30d_mm": round(sum(v for v in passado if v is not None), 1),
        "previsao_7d_mm": round(sum(v for v in previsao if v is not None), 1),
        "dias_sem_dado": sum(v is None for v in chuva),
        "temp_open_meteo": dados["current"]["temperature_2m"],
    }


@flow(name="coleta-clima", log_prints=True)
def coleta():
    municipio = {"municipio": "Uberlândia", "uf": "MG",
                 "latitude": -18.9186, "longitude": -48.2772}
    resultado = buscar_open_meteo(municipio)
    print(resultado)
    return resultado


if __name__ == "__main__":
    coleta()
