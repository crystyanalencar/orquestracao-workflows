"""
Testes da consolidação por município (consolidar e arredondar_temp em
flows/coleta.py).

consolidar recebe os futuros das duas tasks de API; aqui eles são trocados por
objetos com o mesmo result(), então nenhum teste chama API nem banco. Provam a
borda da regra de temperatura depois do arredondamento a uma casa decimal.
Rodam dentro da imagem dos workers, reconstruída para conter o código atual:

    docker compose run --rm --no-deps --build worker python -m unittest discover -s flows -v
"""
import unittest
from decimal import Decimal

from coleta import arredondar_temp, consolidar

MUNICIPIO = {"municipio": "Exemplo", "uf": "MG", "latitude": -19.9, "longitude": -43.9}


class FuturoFalso:
    """Imita o PrefectFuture: result() devolve o valor ou levanta o erro."""

    def __init__(self, valor=None, erro=None):
        self.valor, self.erro = valor, erro

    def result(self):
        if self.erro:
            raise self.erro
        return self.valor


def open_meteo(temp, dias_sem_dado=0):
    return FuturoFalso({"chuva_30d_mm": 120.0, "previsao_7d_mm": 3.0,
                        "dias_sem_dado": dias_sem_dado, "temp_open_meteo": temp})


def consolidar_temps(temp_om, temp_owm, dias_sem_dado=0):
    return consolidar(MUNICIPIO, open_meteo(temp_om, dias_sem_dado), FuturoFalso(temp_owm))


class TestArredondarTemp(unittest.TestCase):

    def test_meio_arredonda_para_cima(self):
        # 28.05 em binário é 28.0499...: partir de str() evita cair para 28.0.
        self.assertEqual(str(arredondar_temp(28.05)), "28.1")

    def test_mantem_uma_casa(self):
        self.assertEqual(str(arredondar_temp(25)), "25.0")


class TestConsolidar(unittest.TestCase):

    def test_diferenca_de_3_0_apos_arredondar_e_ok(self):
        # Bruto, 28.04 - 25.0 > 3.0; gravados, os valores diferem exatamente 3,0.
        linha = consolidar_temps(25.0, 28.04)
        self.assertEqual(linha["status"], "ok")
        self.assertEqual(str(linha["temp_owm"]), "28.0")

    def test_subtracao_em_float_nao_marca_suspeito(self):
        # Em float, 18.1 - 15.1 = 3.0000000000000018.
        self.assertEqual(consolidar_temps(18.1, 15.1)["status"], "ok")

    def test_diferenca_acima_de_3_0_e_suspeito(self):
        # 28.06 arredonda para 28.1: diferença de 3,1.
        self.assertEqual(consolidar_temps(25.0, 28.06)["status"], "suspeito")

    def test_dia_sem_dado_de_chuva_e_suspeito(self):
        self.assertEqual(consolidar_temps(25.0, 25.0, dias_sem_dado=1)["status"], "suspeito")

    def test_fonte_com_erro_vira_falha(self):
        erro = RuntimeError("OpenWeatherMap respondeu HTTP 401 para Exemplo/MG")
        linha = consolidar(MUNICIPIO, open_meteo(25.0), FuturoFalso(erro=erro))
        self.assertEqual(linha["status"], "falha")
        self.assertIn("HTTP 401", linha["erro"])
        self.assertNotIn("temp_owm", linha)


if __name__ == "__main__":
    unittest.main()
