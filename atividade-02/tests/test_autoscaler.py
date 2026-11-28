"""Laço do autoscaler com adaptadores falsos em memória (sem Docker, Celery nem banco)."""
from autoscaler import Autoscaler, Worker


class FakeMetadados:
    def __init__(self, queued=0, running=0):
        self.valor = (queued, running)
        self.erro = None

    def demanda(self):
        if self.erro:
            raise self.erro
        return self.valor


class FakeDocker:
    def __init__(self, n=0):
        self._seq = 0
        self.lista = []
        self.escalados = []
        self.removidos = []
        for _ in range(n):
            self._novo()

    def _novo(self):
        self._seq += 1
        w = Worker(f"w{self._seq}", f"celery@h{self._seq}")
        self.lista.append(w)

    def workers(self):
        return list(self.lista)

    def escalar(self, total):
        self.escalados.append(total)
        while len(self.lista) < total:
            self._novo()

    def remover(self, worker):
        self.removidos.append(worker)
        self.lista.remove(worker)


class FakeCelery:
    def __init__(self, padrao=0):
        self.padrao = padrao
        self.por_nodo = {}
        self.cancelados = []
        self.retomados = []

    def ocupacao(self, worker):
        return self.por_nodo.get(worker.nodo, self.padrao)

    def cancelar_consumo(self, worker):
        self.cancelados.append(worker)

    def retomar_consumo(self, worker):
        self.retomados.append(worker)


class Relogio:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def montar(n_workers, queued=0, running=0, ocupacao=0):
    meta, docker, celery = FakeMetadados(queued, running), FakeDocker(n_workers), FakeCelery(ocupacao)
    linhas, relogio = [], Relogio()
    a = Autoscaler(meta, docker, celery, linhas.append, relogio=relogio)
    return a, meta, docker, celery, linhas, relogio


def ciclo_em(a, relogio, t):
    relogio.t = t
    a.ciclo()


def test_iniciar_retoma_consumo_de_todos():
    a, _, docker, celery, _, _ = montar(3)
    a.iniciar()
    assert celery.retomados == docker.lista
    assert len(celery.retomados) == 3


def test_iniciar_garante_um_worker():
    a, _, docker, _, _, _ = montar(0)
    a.iniciar()
    assert docker.escalados == [1]
    assert len(docker.lista) == 1


def test_sobe_no_pico():
    a, _, docker, _, linhas, relogio = montar(1, queued=15)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    assert docker.escalados == [5]
    assert linhas[-1]["acao"] == "subir"
    assert linhas[-1]["desejado"] == 5


def test_esvazia_e_so_remove_ocioso():
    a, _, docker, celery, linhas, relogio = montar(5)
    a.iniciar()
    ciclo_em(a, relogio, 0)       # folga começa a contar
    assert celery.cancelados == []
    ciclo_em(a, relogio, 60)      # 60 s abaixo: esvazia um
    assert len(celery.cancelados) == 1
    alvo = celery.cancelados[0]
    assert linhas[-1]["acao"] == "esvaziar"
    assert linhas[-1]["worker"] == alvo.container

    celery.por_nodo[alvo.nodo] = 1  # ainda executando
    ciclo_em(a, relogio, 65)
    assert docker.removidos == []

    celery.por_nodo[alvo.nodo] = 0  # terminou
    ciclo_em(a, relogio, 70)
    assert docker.removidos == [alvo]
    assert len(celery.cancelados) == 1  # um por vez


def test_esvazia_o_de_menor_ocupacao():
    a, _, docker, celery, _, relogio = montar(3)
    celery.por_nodo = {"celery@h1": 2, "celery@h2": 0, "celery@h3": 1}
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)
    assert [w.nodo for w in celery.cancelados] == ["celery@h2"]


def test_cancela_esvaziamento_quando_demanda_volta():
    a, meta, docker, celery, linhas, relogio = montar(5, ocupacao=1)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)
    alvo = celery.cancelados[0]
    celery.retomados.clear()

    meta.valor = (10, 0)
    ciclo_em(a, relogio, 65)
    assert celery.retomados == [alvo]
    assert linhas[-1]["acao"] == "cancelar_esvaziamento"
    assert docker.removidos == []
    assert docker.escalados == []  # a vaga veio do worker que já estava de pé

    celery.por_nodo[alvo.nodo] = 0  # voltou a ativo: ocioso não é removido
    ciclo_em(a, relogio, 70)
    assert docker.removidos == []


def test_limite_de_esvaziamento():
    a, _, docker, celery, linhas, relogio = montar(5, ocupacao=1)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)
    alvo = celery.cancelados[0]
    celery.retomados.clear()

    ciclo_em(a, relogio, 659)
    assert celery.retomados == []
    ciclo_em(a, relogio, 660)
    assert celery.retomados == [alvo]
    assert any(l["acao"] == "esvaziamento_abortado" and l["worker"] == alvo.container
               for l in linhas)
    assert docker.removidos == []


def test_worker_sem_resposta_nao_e_escolhido():
    a, _, docker, celery, linhas, relogio = montar(5, ocupacao=None)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)
    ciclo_em(a, relogio, 65)
    assert celery.cancelados == []
    assert docker.removidos == []
    assert linhas[-1]["acao"] == "manter"


def test_falha_de_io_nao_derruba():
    a, meta, _, _, linhas, relogio = montar(1)
    a.iniciar()
    meta.erro = RuntimeError("banco fora")
    ciclo_em(a, relogio, 0)  # não levanta
    assert linhas[-1]["acao"] == "erro"


def test_todo_ciclo_registra_uma_linha_com_as_colunas():
    a, _, _, _, linhas, relogio = montar(1)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 5)
    assert len(linhas) == 2
    assert set(linhas[0]) == {"timestamp", "queued", "running", "desejado",
                              "ativos", "esvaziando", "acao", "worker"}
    assert linhas[0]["acao"] == "manter"
