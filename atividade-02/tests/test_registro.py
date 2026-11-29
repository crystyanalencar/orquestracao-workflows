"""registro_padrao: CSV com cabeçalho e permissões abertas para o usuário do host."""
import csv
import os
import stat

from autoscaler import COLUNAS, registro_padrao


def _modo(p):
    return stat.S_IMODE(os.stat(p).st_mode)


def _linha(acao="manter"):
    return {"timestamp": "t", "queued": 0, "running": None, "desejado": 1,
            "ativos": 1, "esvaziando": 0, "acao": acao, "worker": ""}


def test_cria_pasta_777_e_csv_666_com_cabecalho(tmp_path):
    csv_path = tmp_path / "saida" / "autoscaler.csv"
    escrever = registro_padrao(csv_path)
    escrever(_linha())
    escrever(_linha("subir"))
    assert _modo(csv_path.parent) == 0o777
    assert _modo(csv_path) == 0o666
    with csv_path.open(encoding="utf-8") as f:
        linhas = list(csv.DictReader(f))
    assert list(linhas[0].keys()) == COLUNAS
    assert [l["acao"] for l in linhas] == ["manter", "subir"]
    assert linhas[0]["running"] == ""


def test_corrige_permissao_de_execucao_anterior(tmp_path):
    saida = tmp_path / "saida"
    saida.mkdir(mode=0o755)
    os.chmod(saida, 0o755)
    csv_path = saida / "autoscaler.csv"
    csv_path.write_text(",".join(COLUNAS) + "\n", encoding="utf-8")
    os.chmod(csv_path, 0o644)
    registro_padrao(csv_path)
    assert _modo(saida) == 0o777
    assert _modo(csv_path) == 0o666


def test_csv_apagado_em_execucao_volta_666(tmp_path):
    csv_path = tmp_path / "saida" / "autoscaler.csv"
    escrever = registro_padrao(csv_path)
    escrever(_linha())
    csv_path.unlink()
    escrever(_linha())
    assert _modo(csv_path) == 0o666
    assert csv_path.read_text(encoding="utf-8").startswith("timestamp,")


def test_recria_pasta_apagada_com_o_autoscaler_no_ar(tmp_path):
    csv_path = tmp_path / "saida" / "autoscaler.csv"
    escrever = registro_padrao(csv_path)
    escrever(_linha())
    csv_path.unlink()
    csv_path.parent.rmdir()  # rm -rf saida/ entre dois picos
    escrever(_linha("subir"))
    assert _modo(csv_path.parent) == 0o777
    with csv_path.open(encoding="utf-8") as f:
        linhas = list(csv.DictReader(f))
    assert [l["acao"] for l in linhas] == ["subir"]
