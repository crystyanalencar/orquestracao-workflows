"""Autoscaler dos workers Celery: laço de controle com adaptadores injetáveis.

A cada ciclo lê a demanda no banco de metadados do Airflow, aplica a regra pura
(`regra.decidir`) e age no Docker e no Celery. Descer nunca mata task em execução:
o worker escolhido primeiro para de consumir a fila (cancel_consumer), e só é
removido quando `active` e `reserved` ficam vazios. Cada worker está `ativo` ou
`esvaziando`; o esvaziamento não trava o laço.

Só usa a biblioteca padrão e psycopg2 (importado sob demanda), para rodar tanto na
imagem do Airflow (testes) quanto numa imagem Alpine mínima.
"""
from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional, Protocol

from regra import Estado, decidir, desejado

COLUNAS = ["timestamp", "queued", "running", "desejado", "ativos", "esvaziando", "acao", "worker"]


@dataclass(frozen=True)
class Worker:
    container: str   # nome do container
    nodo: str        # "celery@<hostname>"


class Metadados(Protocol):
    def demanda(self) -> tuple[int, int]: ...            # (queued, running) em task_instance


class Docker(Protocol):
    def workers(self) -> list[Worker]: ...                # containers do airflow-worker em execução
    def escalar(self, total: int) -> None: ...            # compose up --scale airflow-worker=total
    def remover(self, worker: Worker) -> None: ...        # docker stop -t 120 + docker rm


class Celery(Protocol):
    def ocupacao(self, worker: Worker) -> Optional[int]: ...  # active + reserved; None se não respondeu
    def cancelar_consumo(self, worker: Worker) -> None: ...
    def retomar_consumo(self, worker: Worker) -> None: ...


def _avisar(msg: str) -> None:
    print(f"[autoscaler] {msg}", file=sys.stderr, flush=True)


class Autoscaler:
    def __init__(self, metadados: Metadados, docker: Docker, celery: Celery,
                 registro: Callable[[dict], None], relogio: Callable[[], float] = time.monotonic,
                 limite_esvaziamento: float = 600.0, espera: float = 60.0,
                 concorrencia: int = 2, minimo: int = 1, maximo: int = 5):
        self._meta = metadados
        self._docker = docker
        self._celery = celery
        self._registro = registro
        self._relogio = relogio
        self._limite = limite_esvaziamento
        self._espera = espera
        self._concorrencia = concorrencia
        self._minimo = minimo
        self._maximo = maximo
        self._esvaziando: dict[str, tuple[Worker, float]] = {}  # nodo -> (worker, início)
        self._abaixo_desde: Optional[float] = None

    # ------------------------------------------------------------------ partida
    def iniciar(self) -> None:
        """Devolve todo worker à fila e garante pelo menos um de pé.

        Se o autoscaler anterior morreu no meio de um esvaziamento, o worker ficou
        sem consumir a fila; o add_consumer aqui desfaz isso.
        """
        self._esvaziando.clear()
        self._abaixo_desde = None
        workers = self._docker.workers()
        for w in workers:
            try:
                self._celery.retomar_consumo(w)
            except Exception as exc:  # um worker que não responde não impede a partida
                _avisar(f"retomar_consumo falhou em {w.container}: {exc}")
        if not workers:
            _avisar(f"iniciar: nenhum worker em execucao; subindo {self._minimo}")
            self._docker.escalar(self._minimo)
        else:
            _avisar(f"iniciar: {len(workers)} worker(s) em execucao, consumo da fila retomado")

    # ------------------------------------------------------------------- ciclo
    def ciclo(self) -> None:
        """Um passo do laço. Nunca levanta exceção: falha vira linha com acao='erro'."""
        try:
            self._passo()
        except Exception as exc:
            try:
                self._registrar(None, None, None, None, None, "erro", f"{type(exc).__name__}: {exc}")
            except Exception as exc2:
                _avisar(f"falha ao registrar erro: {exc2} (erro original: {exc})")

    def _passo(self) -> None:
        agora = self._relogio()
        queued, running = self._meta.demanda()
        workers = self._docker.workers()
        existentes = {w.nodo for w in workers}

        # Container que sumiu por fora (down, crash) deixa de estar esvaziando.
        for nodo in list(self._esvaziando):
            if nodo not in existentes:
                del self._esvaziando[nodo]

        d = desejado(queued, running, self._concorrencia, self._minimo, self._maximo)

        def registrar(acao: str, worker: str) -> None:
            # Contagens do momento do registro: cada evento sai na hora em que acontece.
            ativos_agora = sum(1 for w in workers if w.nodo not in self._esvaziando)
            self._registrar(queued, running, d, ativos_agora, len(self._esvaziando), acao, worker)

        self._acompanhar_esvaziamentos(agora, workers, registrar)

        ativos = [w for w in workers if w.nodo not in self._esvaziando]
        estado = Estado(len(ativos), len(self._esvaziando), self._abaixo_desde)
        dec = decidir(queued, running, estado, agora, self._espera,
                      self._concorrencia, self._minimo, self._maximo)
        self._abaixo_desde = dec.abaixo_desde
        acao, alvo = dec.acao, ""

        if acao == "subir":
            self._docker.escalar(dec.alvo_ativos + len(self._esvaziando))
            workers = self._docker.workers()
        elif acao == "esvaziar":
            escolhido = self._menos_ocupado(ativos)
            if escolhido is None:
                # Nenhum ativo respondeu: não esvazia às cegas; tenta de novo no próximo ciclo.
                acao = "manter"
                self._abaixo_desde = estado.abaixo_desde
            else:
                self._cancelar_consumo(escolhido)
                self._esvaziando[escolhido.nodo] = (escolhido, agora)
                alvo = escolhido.container
        elif acao == "cancelar_esvaziamento":
            # Devolve o que está esvaziando há menos tempo (o mais provável de ainda ter vaga).
            nodo, (w, _) = max(self._esvaziando.items(), key=lambda kv: kv[1][1])
            try:
                self._celery.retomar_consumo(w)
                del self._esvaziando[nodo]
                alvo = w.container
            except Exception as exc:
                # O worker não voltou à fila: a subida não pode ficar esperando por ele.
                # Ele segue esvaziando (sai quando ocioso ou no limite) e sobe container novo.
                _avisar(f"retomar_consumo falhou em {w.container}: {exc}; subindo container novo")
                registrar("erro", f"{w.container}: retomar_consumo falhou: {type(exc).__name__}: {exc}")
                acao = "subir"
                # Teto da diretoria vale para containers de pé, contando o que esvazia.
                self._docker.escalar(min(self._maximo, d + len(self._esvaziando)))
                workers = self._docker.workers()

        registrar(acao, alvo)

    def _acompanhar_esvaziamentos(self, agora: float, workers: list[Worker],
                                  registrar: Callable[[str, str], None]) -> None:
        """Remove quem terminou de esvaziar; aborta quem passou do limite.

        Nenhuma falha aqui interrompe o ciclo: a decisão de subir nunca fica refém
        de um worker que não responde.
        """
        for nodo, (w, inicio) in list(self._esvaziando.items()):
            ocup = self._celery.ocupacao(w)
            if ocup == 0:
                try:
                    self._docker.remover(w)
                except Exception as exc:
                    # Continua esvaziando; nova tentativa no próximo ciclo.
                    _avisar(f"remover falhou em {w.container}: {exc}")
                    registrar("erro", f"{w.container}: remover falhou: {type(exc).__name__}: {exc}")
                    continue
                del self._esvaziando[nodo]
                workers.remove(w)
                registrar("remover", w.container)
            elif agora - inicio >= self._limite:
                # Só sai de _esvaziando quando voltou à fila ou foi removido: se nada
                # der certo, o worker (que não consome a fila) não pode ser contado
                # como ativo.
                # Cada try cobre só a chamada de I/O: uma falha ao registrar não pode
                # ser confundida com falha da ação.
                try:
                    self._celery.retomar_consumo(w)
                except Exception as exc:
                    erro_retomar = exc
                else:
                    del self._esvaziando[nodo]
                    registrar("esvaziamento_abortado", w.container)
                    continue
                # Celery inacessível e consumo cancelado: capacidade inútil. Remove o
                # container; docker stop -t 120 faz desligamento a quente, e o atraso
                # da DAG (até 60 s) mais a captura cabem nesse prazo.
                _avisar(f"retomar_consumo falhou em {w.container}: {erro_retomar}; removendo")
                registrar("esvaziamento_abortado",
                          f"{w.container}: retomar_consumo falhou: "
                          f"{type(erro_retomar).__name__}: {erro_retomar}")
                try:
                    self._docker.remover(w)
                except Exception as exc2:
                    # Continua esvaziando, com novo prazo; nova tentativa depois.
                    self._esvaziando[nodo] = (w, agora)
                    _avisar(f"remover falhou em {w.container}: {exc2}")
                    registrar("erro", f"{w.container}: remover falhou: {type(exc2).__name__}: {exc2}")
                    continue
                del self._esvaziando[nodo]
                workers.remove(w)
                registrar("remover", w.container)

    def _menos_ocupado(self, ativos: list[Worker]) -> Optional[Worker]:
        """Ativo com menor ocupação conhecida; quem não respondeu (None) não é candidato."""
        candidatos = []
        for w in ativos:
            ocup = self._celery.ocupacao(w)
            if ocup is not None:
                candidatos.append((ocup, w.container, w))
        return min(candidatos)[2] if candidatos else None

    def _cancelar_consumo(self, w: Worker) -> None:
        try:
            self._celery.cancelar_consumo(w)
        except Exception:
            # Não sabemos se o cancel chegou: devolve à fila para não ficar parado contado como ativo.
            try:
                self._celery.retomar_consumo(w)
            except Exception as exc:
                _avisar(f"retomar_consumo apos falha em {w.container}: {exc}")
            raise

    def _registrar(self, queued, running, d, ativos, esvaziando, acao, worker) -> None:
        self._registro({
            "timestamp": datetime.now().astimezone().isoformat(timespec="seconds"),
            "queued": queued, "running": running, "desejado": d,
            "ativos": ativos, "esvaziando": esvaziando,
            "acao": acao, "worker": worker,
        })


# =============================================================================
# Adaptadores reais (sem teste unitário; exercitados ao vivo na Task 7)
# =============================================================================
TIMEOUT = 30
APP_CELERY = "airflow.providers.celery.executors.celery_executor.app"


def _rodar(cmd: list[str], timeout: float = TIMEOUT) -> str:
    return subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=timeout).stdout


class MetadadosPg:
    """Mesma base da consulta do KEDA no Helm chart: task_instance em queued/running."""

    SQL = ("SELECT count(*) FILTER (WHERE state = 'queued'), "
           "count(*) FILTER (WHERE state = 'running') FROM task_instance")

    def __init__(self, dsn: str):
        self._dsn = dsn

    def demanda(self) -> tuple[int, int]:
        import psycopg2  # sob demanda: os testes unitários não precisam de banco

        conn = psycopg2.connect(self._dsn, connect_timeout=10)
        try:
            with conn.cursor() as cur:
                cur.execute(self.SQL)
                queued, running = cur.fetchone()
            return int(queued), int(running)
        finally:
            conn.close()


def itens_compose_ps(saida: str) -> list[dict]:
    """Saída de `docker compose ps --format json`: array JSON ou um objeto por linha,
    conforme a versão do Compose v2."""
    saida = saida.strip()
    if not saida:
        return []
    if saida.startswith("["):
        return json.loads(saida)
    return [json.loads(l) for l in saida.splitlines() if l.strip()]


# Estados de container que não executam nada e só ocupam lugar na contagem do --scale.
PARADOS = {"created", "exited", "dead"}


def parados(itens: list[dict], servico: str) -> list[str]:
    """Nomes dos containers do serviço que estão parados (criados, saídos ou mortos)."""
    return sorted(i["Name"] for i in itens
                  if i.get("Service") == servico and i.get("State") in PARADOS)


class DockerCli:
    """Workers dinâmicos do projeto compose `airflow-workers`."""

    SERVICO = "airflow-worker"

    def __init__(self, atividade_dir: str):
        arquivo = f"{atividade_dir}/maquina-2-workers/docker-compose-workers-dinamicos.yaml"
        self._compose = ["docker", "compose", "-p", "airflow-workers", "-f", arquivo]
        # Cache por ID do container: o Compose reaproveita nomes (...-worker-1) em
        # containers novos, e o hostname (= ID curto) muda a cada criação.
        self._hostnames: dict[str, str] = {}

    def _ps(self, *extra: str) -> list[dict]:
        return itens_compose_ps(_rodar(self._compose + ["ps", *extra, "--format", "json"]))

    def workers(self) -> list[Worker]:
        itens = sorted((i for i in self._ps()
                        if i.get("Service") == self.SERVICO and i.get("State") == "running"),
                       key=lambda i: i["Name"])
        return [Worker(i["Name"], f"celery@{self._hostname(i.get('ID') or i['Name'])}")
                for i in itens]

    def _hostname(self, ref: str) -> str:
        if ref not in self._hostnames:
            self._hostnames[ref] = _rodar(
                ["docker", "inspect", "-f", "{{.Config.Hostname}}", ref]).strip()
        return self._hostnames[ref]

    def escalar(self, total: int) -> None:
        # Container parado (crash, "docker stop" por fora) conta no --scale: com um
        # parado e total=2, o Compose o religaria em vez de criar um novo, ou até
        # pararia um que está rodando para acertar a conta. Sem os parados, a conta
        # fica só com os que rodam e o "up" apenas acrescenta (o autoscaler só usa
        # escalar para subir; descer é sempre esvaziar + remover).
        for nome in parados(self._ps("-a"), self.SERVICO):
            try:
                _rodar(["docker", "rm", nome])
            except subprocess.CalledProcessError as exc:
                _avisar(f"docker rm {nome} falhou: {(exc.stderr or '').strip() or exc}")
        # --no-deps: o "up" mexe só neste serviço.
        _rodar(self._compose + ["up", "-d", "--no-deps", "--no-recreate", "--scale",
                                f"{self.SERVICO}={total}", self.SERVICO], timeout=180)

    def remover(self, worker: Worker) -> None:
        # stop -t 120: folga do desligamento a quente; o timeout do subprocess cobre essa espera.
        _rodar(["docker", "stop", "-t", "120", worker.container], timeout=180)
        _rodar(["docker", "rm", worker.container])


class CeleryCli:
    """Fala com cada worker pelo próprio container (docker exec ... celery).

    Comportamento conferido ao vivo no Celery do Airflow 2.10.3:
      - `inspect active|reserved --json -d <nodo>` imprime no stdout só
        {"celery@<host>": [...tasks...]}; os avisos do Airflow vão para o stderr;
      - nó que não responde: "Error: No nodes replied within time constraint" e
        código de saída 69, no inspect e no control cancel_consumer/add_consumer.
        Com check=True, _rodar levanta exceção nesse caso.
      - add_consumer num worker que já consome a fila responde OK (idempotente).
    """

    def _cmd(self, worker: Worker, *args: str) -> list[str]:
        return ["docker", "exec", worker.container, "celery", "--app", APP_CELERY,
                *args, "-d", worker.nodo]

    def _contar(self, worker: Worker, tipo: str) -> Optional[int]:
        try:
            r = subprocess.run(self._cmd(worker, "inspect", tipo, "--json", "--timeout", "5"),
                               capture_output=True, text=True, timeout=TIMEOUT)
            payload = json.loads(r.stdout.strip() or "{}")
        except (subprocess.SubprocessError, OSError, ValueError):
            return None
        itens = payload.get(worker.nodo) if isinstance(payload, dict) else None
        return len(itens) if isinstance(itens, list) else None

    def ocupacao(self, worker: Worker) -> Optional[int]:
        # reserved ANTES de active: uma task só anda reserved -> active. Na ordem
        # inversa, a que mudasse entre as duas consultas escaparia das duas e o
        # worker pareceria ocioso.
        reservados = self._contar(worker, "reserved")
        if reservados is None:
            return None
        ativos = self._contar(worker, "active")
        if ativos is None:
            return None
        return ativos + reservados

    # --timeout 5: o padrão do control é 1 s, curto para um worker ocupado responder.
    def cancelar_consumo(self, worker: Worker) -> None:
        _rodar(self._cmd(worker, "control", "--timeout", "5", "cancel_consumer", "default"))

    def retomar_consumo(self, worker: Worker) -> None:
        _rodar(self._cmd(worker, "control", "--timeout", "5", "add_consumer", "default"))


# =============================================================================
# Principal
# =============================================================================
def _liberar(caminho: Path, modo: int) -> None:
    """chmod explícito (o umask corta o modo do mkdir/open). Falha só avisa."""
    try:
        os.chmod(caminho, modo)
    except OSError as exc:
        _avisar(f"chmod {oct(modo)} em {caminho} falhou: {exc}")


def registro_padrao(caminho_csv: Path) -> Callable[[dict], None]:
    """Linha legível no stdout e linha no CSV (cabeçalho só na criação).

    No container o autoscaler roda como root (por causa do socket do Docker), e
    saida/ e o CSV nasceriam root no host: o usuário não conseguiria apagar nem
    sobrescrever sem sudo. Por isso a pasta fica 0o777 e o CSV 0o666, também
    quando já existem de uma execução anterior.
    """
    caminho_csv.parent.mkdir(parents=True, exist_ok=True)
    _liberar(caminho_csv.parent, 0o777)
    if caminho_csv.exists():
        _liberar(caminho_csv, 0o666)

    def escrever(linha: dict) -> None:
        print(f"{linha['timestamp']} queued={linha['queued']} running={linha['running']} "
              f"desejado={linha['desejado']} ativos={linha['ativos']} "
              f"esvaziando={linha['esvaziando']} acao={linha['acao']} worker={linha['worker']}",
              flush=True)
        if not caminho_csv.parent.exists():  # saida/ apagada com o autoscaler no ar
            caminho_csv.parent.mkdir(parents=True, exist_ok=True)
            _liberar(caminho_csv.parent, 0o777)
        novo = not caminho_csv.exists() or caminho_csv.stat().st_size == 0
        with caminho_csv.open("a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=COLUNAS)
            if novo:
                w.writeheader()
            w.writerow({k: ("" if linha[k] is None else linha[k]) for k in COLUNAS})
        if novo:  # criado agora (ou recriado depois de apagado com o autoscaler no ar)
            _liberar(caminho_csv, 0o666)

    return escrever


def main() -> None:
    atividade_dir = os.environ["ATIVIDADE_DIR"]
    dsn = os.environ["METADADOS_DSN"]
    intervalo = float(os.environ.get("INTERVALO", "5"))
    # Mesma concorrência dos workers: vem do comum/airflow.env (env_file do compose).
    concorrencia = int(os.environ.get("AIRFLOW__CELERY__WORKER_CONCURRENCY", "2"))

    a = Autoscaler(MetadadosPg(dsn), DockerCli(atividade_dir), CeleryCli(),
                   registro_padrao(Path(atividade_dir) / "autoscaler" / "saida" / "autoscaler.csv"),
                   concorrencia=concorrencia)
    while True:  # a partida só segue com o Docker respondendo
        try:
            a.iniciar()
            break
        except Exception as exc:
            _avisar(f"iniciar falhou, nova tentativa em {intervalo}s: {exc}")
            time.sleep(intervalo)
    while True:
        inicio = time.monotonic()
        a.ciclo()
        time.sleep(max(0.0, intervalo - (time.monotonic() - inicio)))


if __name__ == "__main__":
    main()
