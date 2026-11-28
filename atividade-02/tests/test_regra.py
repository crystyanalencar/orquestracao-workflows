"""Regra pura do autoscaler: quantos workers a demanda pede e o que fazer a cada ciclo."""
from regra import Estado, decidir, desejado


def test_desejado_sem_demanda_e_um():
    assert desejado(0, 0) == 1


def test_desejado_limitado_a_cinco():
    assert desejado(15, 0) == 5


def test_desejado_arredonda_para_cima():
    assert desejado(3, 0) == 2


def test_desejado_conta_running():
    assert desejado(0, 4) == 2


def test_desejado_demanda_enorme():
    assert desejado(100, 100) == 5


def test_pico_sobe_ate_o_desejado():
    d = decidir(15, 0, Estado(1, 0, None), 0)
    assert d.acao == "subir"
    assert d.alvo_ativos == 5
    assert d.abaixo_desde is None


def test_folga_comeca_a_contar():
    d = decidir(0, 0, Estado(5, 0, None), 100)
    assert d.acao == "manter"
    assert d.abaixo_desde == 100


def test_folga_dentro_da_espera_mantem():
    d = decidir(0, 0, Estado(5, 0, 100), 159)
    assert d.acao == "manter"
    assert d.abaixo_desde == 100


def test_folga_completa_esvazia_um():
    d = decidir(0, 0, Estado(5, 0, 100), 160)
    assert d.acao == "esvaziar"
    assert d.alvo_ativos == 4
    assert d.abaixo_desde is None


def test_um_esvaziamento_por_vez():
    d = decidir(0, 0, Estado(4, 1, None), 200)
    assert d.acao == "manter"
    assert d.abaixo_desde is None


def test_demanda_volta_durante_esvaziamento():
    d = decidir(6, 0, Estado(2, 1, None), 0)
    assert d.acao == "cancelar_esvaziamento"
    assert d.alvo_ativos == 3
    assert d.abaixo_desde is None


def test_nunca_abaixo_de_um():
    d = decidir(0, 0, Estado(1, 0, 0), 1000)
    assert d.acao == "manter"


def test_oscilacao_zera_a_contagem():
    d = decidir(4, 0, Estado(2, 0, 100), 130)
    assert d.acao == "manter"
    assert d.abaixo_desde is None
