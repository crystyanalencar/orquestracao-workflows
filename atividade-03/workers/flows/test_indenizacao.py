"""
Testes da indenização: regra de decisão por apólice (decidir) e validação dos
parâmetros que escolhem a coleta (obter_coleta).

Dados montados à mão, não vindos da coleta: provam as quatro saídas e as
bordas da faixa de alerta sem depender do clima do dia. Os casos de
obter_coleta falham antes de abrir conexão, então nenhum precisa de banco.
Rodam dentro da imagem dos workers, reconstruída para conter o código atual:

    docker compose run --rm --no-deps --build worker python -m unittest discover -s flows -v
"""
import unittest
from decimal import Decimal

from indenizacao import decidir, obter_coleta

# limite 150 mm: faixa de alerta vai de 150 a 180 mm (1,2 × limite)
APOLICE = {
    "apolice": "TESTE-01",
    "municipio": "Exemplo",
    "uf": "MG",
    "limite_chuva_mm": Decimal("150"),
    "valor_segurado": Decimal("100000"),
    "fator": Decimal("0.4"),
}


def municipio(chuva, previsao, status="ok"):
    return {
        "chuva_30d_mm": Decimal(chuva),
        "previsao_7d_mm": Decimal(previsao),
        "flow_run_id": "00000000-0000-0000-0000-000000000000",
        "status": status,
    }


class TestDecidir(unittest.TestCase):

    def test_chuva_abaixo_do_limite_indeniza(self):
        d = decidir(APOLICE, municipio("140", "0"))
        self.assertEqual(d["decisao"], "indenizacao")
        # Comparar o texto: Decimal("40000") == Decimal("40000.00") é True,
        # então só str() prova que o valor saiu com duas casas.
        self.assertEqual(str(d["valor_indenizacao"]), "40000.00")

    def test_chuva_na_faixa_e_previsao_seca_gera_alerta(self):
        self.assertEqual(decidir(APOLICE, municipio("160", "2"))["decisao"], "alerta")

    def test_chuva_igual_ao_limite_gera_alerta(self):
        self.assertEqual(decidir(APOLICE, municipio("150", "2"))["decisao"], "alerta")

    def test_chuva_igual_a_1_2_limite_gera_alerta(self):
        self.assertEqual(decidir(APOLICE, municipio("180", "2"))["decisao"], "alerta")

    def test_chuva_acima_da_faixa_nao_gera_alerta(self):
        self.assertEqual(decidir(APOLICE, municipio("180.1", "2"))["decisao"], "sem_gatilho")

    def test_previsao_de_5_mm_tira_o_alerta(self):
        self.assertEqual(decidir(APOLICE, municipio("160", "5"))["decisao"], "sem_gatilho")

    def test_municipio_suspeito_vai_para_conferencia(self):
        # chuva abaixo do limite, mas o dado não é confiável: não indeniza
        d = decidir(APOLICE, municipio("100", "0", status="suspeito"))
        self.assertEqual(d["decisao"], "conferencia")
        self.assertIsNone(d["valor_indenizacao"])

    def test_municipio_sem_coleta_vai_para_conferencia(self):
        self.assertEqual(decidir(APOLICE, None)["decisao"], "conferencia")


class TestObterColeta(unittest.TestCase):

    def test_data_e_id_juntos_falham(self):
        with self.assertRaisesRegex(ValueError, "não os dois"):
            obter_coleta("2026-12-12", "00000000-0000-0000-0000-000000000000")

    def test_id_sem_valor_falha(self):
        # Template da Automation renderizado sem valor chega como "" ou "None".
        for vazio in ("", "None", "  "):
            with self.subTest(vazio=vazio):
                with self.assertRaisesRegex(ValueError, "sem valor"):
                    obter_coleta(None, vazio)


if __name__ == "__main__":
    unittest.main()
