"""Regra pura do autoscaler (sem I/O): quantos workers a demanda pede e o que fazer agora.

Sinal: o mesmo do KEDA no Helm chart do Airflow, ceil((queued + running) / concorrencia),
limitado entre minimo e maximo. Sobe na hora; desce um worker por vez, só depois de a
demanda ficar abaixo da capacidade por `espera` segundos seguidos.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Literal, Optional


@dataclass(frozen=True)
class Estado:
    ativos: int                     # workers consumindo a fila
    esvaziando: int                 # workers com consumo cancelado, ainda de pé
    abaixo_desde: Optional[float]   # instante em que a demanda ficou abaixo da capacidade


@dataclass(frozen=True)
class Decisao:
    acao: Literal["subir", "esvaziar", "cancelar_esvaziamento", "manter"]
    alvo_ativos: int
    abaixo_desde: Optional[float]


def desejado(queued: int, running: int, concorrencia: int = 2,
             minimo: int = 1, maximo: int = 5) -> int:
    """Workers necessários para a demanda, entre minimo e maximo."""
    n = math.ceil((queued + running) / concorrencia)
    return max(minimo, min(maximo, n))


def decidir(queued: int, running: int, estado: Estado, agora: float,
            espera: float = 60.0, concorrencia: int = 2,
            minimo: int = 1, maximo: int = 5) -> Decisao:
    """Um passo da máquina de estados. A capacidade útil conta só os ativos."""
    d = desejado(queued, running, concorrencia, minimo, maximo)
    ativos = estado.ativos

    if d > ativos:
        if estado.esvaziando > 0:
            # A vaga mais rápida é o worker que já está de pé esvaziando.
            return Decisao("cancelar_esvaziamento", ativos + 1, None)
        return Decisao("subir", d, None)

    if d < ativos:
        if estado.esvaziando > 0:
            # Um esvaziamento por vez; a contagem recomeça quando ele terminar.
            return Decisao("manter", ativos, None)
        if estado.abaixo_desde is None:
            return Decisao("manter", ativos, agora)
        if agora - estado.abaixo_desde >= espera:
            return Decisao("esvaziar", ativos - 1, None)
        return Decisao("manter", ativos, estado.abaixo_desde)

    # Demanda igual à capacidade: qualquer oscilação zera a contagem.
    return Decisao("manter", ativos, None)
