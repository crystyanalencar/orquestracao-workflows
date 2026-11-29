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
        self.falha_escalar = None
        self.falha_remover = None
        for _ in range(n):
            self._novo()

    def _novo(self):
        self._seq += 1
        w = Worker(f"w{self._seq}", f"celery@h{self._seq}")
        self.lista.append(w)

    def workers(self):
        return list(self.lista)

    def escalar(self, total):
        if self.falha_escalar:
            raise self.falha_escalar
        self.escalados.append(total)
        while len(self.lista) < total:
            self._novo()

    def remover(self, worker):
        if self.falha_remover:
            raise self.falha_remover
        self.removidos.append(worker)
        self.lista.remove(worker)


class FakeCelery:
    def __init__(self, padrao=0):
        self.padrao = padrao
        self.por_nodo = {}
        self.cancelados = []
        self.retomados = []
        self.falha_retomar = None

    def ocupacao(self, worker):
        return self.por_nodo.get(worker.nodo, self.padrao)

    def cancelar_consumo(self, worker):
        self.cancelados.append(worker)

    def retomar_consumo(self, worker):
        if self.falha_retomar:
            raise self.falha_retomar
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


def test_aborto_com_retomar_falhando_remove_e_segue():
    a, meta, docker, celery, linhas, relogio = montar(5, ocupacao=1)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)
    alvo = celery.cancelados[0]
    celery.falha_retomar = RuntimeError("celery fora")

    ciclo_em(a, relogio, 660)
    abortos = [l for l in linhas if l["acao"] == "esvaziamento_abortado"]
    assert len(abortos) == 1
    assert alvo.container in abortos[0]["worker"] and "celery fora" in abortos[0]["worker"]
    assert docker.removidos == [alvo]
    assert linhas[-1]["acao"] != "erro"  # a decisão do ciclo ainda rodou

    meta.valor = (15, 0)  # pico depois: a subida não fica travada
    ciclo_em(a, relogio, 665)
    assert docker.escalados == [5]
    assert linhas[-1]["acao"] == "subir"


def test_aborto_com_retomar_e_remover_falhando_nao_conta_como_ativo():
    a, meta, docker, celery, linhas, relogio = montar(5, ocupacao=1)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)  # 4 ativos + 1 esvaziando
    alvo = celery.cancelados[0]
    celery.falha_retomar = RuntimeError("celery fora")
    docker.falha_remover = RuntimeError("docker fora")

    ciclo_em(a, relogio, 660)  # limite: nem volta à fila nem sai
    assert docker.removidos == []
    assert linhas[-1]["ativos"] == 4 and linhas[-1]["esvaziando"] == 1

    meta.valor = (10, 0)  # desejado 5: o quebrado não conta como vaga
    celery.falha_retomar = None
    ciclo_em(a, relogio, 665)  # devolve à fila o que esvaziava
    assert celery.retomados[-1] == alvo
    assert linhas[-1]["acao"] == "cancelar_esvaziamento"
    assert linhas[-1]["ativos"] == 5 and linhas[-1]["esvaziando"] == 0


def test_aborto_com_falha_ao_registrar_nao_remove_worker_que_voltou_a_fila():
    a, meta, docker, celery, linhas, relogio = montar(5, ocupacao=1)

    def registro(linha):
        if linha["acao"] == "esvaziamento_abortado":
            raise OSError("disco cheio")
        linhas.append(linha)

    a._registro = registro
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)
    alvo = celery.cancelados[0]

    ciclo_em(a, relogio, 660)  # limite: add_consumer dá certo, registrar falha
    assert celery.retomados[-1] == alvo
    assert docker.removidos == []  # o worker que voltou à fila continua de pé
    assert linhas[-1]["acao"] == "erro" and "disco cheio" in linhas[-1]["worker"]


def test_cancelar_esvaziamento_com_retomar_falhando_respeita_teto_de_5():
    a, meta, docker, celery, linhas, relogio = montar(5, ocupacao=1)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)  # 4 ativos + 1 esvaziando
    celery.falha_retomar = RuntimeError("celery fora")

    meta.valor = (10, 0)  # desejado 5
    ciclo_em(a, relogio, 65)
    # Teto de 5 containers de pé, contando o que segue esvaziando: não passa de 5.
    assert docker.escalados == [5]
    assert len(docker.lista) == 5
    assert linhas[-1]["acao"] == "subir"
    assert linhas[-1]["ativos"] == 4 and linhas[-1]["esvaziando"] == 1


def test_evento_registrado_mesmo_se_o_resto_do_ciclo_falha():
    a, meta, docker, celery, linhas, relogio = montar(5, ocupacao=0)
    a.iniciar()
    ciclo_em(a, relogio, 0)
    ciclo_em(a, relogio, 60)
    alvo = celery.cancelados[0]

    meta.valor = (15, 0)
    docker.falha_escalar = RuntimeError("compose fora")
    ciclo_em(a, relogio, 65)  # remove o ocioso e depois falha ao subir
    assert [l["acao"] for l in linhas[-2:]] == ["remover", "erro"]
    assert linhas[-2]["worker"] == alvo.container
