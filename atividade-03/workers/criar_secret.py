"""
criar_secret.py — grava credenciais como Secret Blocks no Prefect.

Cada bloco vem de uma variável de ambiente; só os definidos são gravados,
então trocar um não exige os outros. Os flows leem os blocos pelo nome.

    OWM_API_KEY     -> owm-api-key     (chave do OpenWeatherMap)
    CALANGO_DB_URL  -> calango-db-url  (postgresql://usuario:senha@host:porta/calango)

Uso:
    read -rs OWM_API_KEY && export OWM_API_KEY
    docker compose run --rm -e OWM_API_KEY worker python criar_secret.py
"""
import os
import sys

from prefect.blocks.system import Secret

BLOCOS = {
    "owm-api-key": "OWM_API_KEY",
    "calango-db-url": "CALANGO_DB_URL",
}


def main() -> None:
    gravados = []
    for nome_bloco, variavel in BLOCOS.items():
        valor = os.environ.get(variavel, "").strip()
        if not valor:
            continue
        # overwrite=True: trocar a credencial é só rodar de novo.
        Secret(value=valor).save(nome_bloco, overwrite=True)
        gravados.append(nome_bloco)

    if not gravados:
        sys.exit("Nenhuma variável definida: " + ", ".join(BLOCOS.values()))

    # Só os nomes: nenhum valor, nem parcial, vai para o log.
    print("Secrets gravados: " + ", ".join(gravados))


if __name__ == "__main__":
    main()
