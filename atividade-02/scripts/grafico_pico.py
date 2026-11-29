"""Gera o grafico de autoscaling a partir do CSV do autoscaler.

Uso: grafico_pico.py <autoscaler.csv> <saida.png>
Eixo esquerdo: demanda (queued + running). Eixo direito: workers ativos (degraus, 0 a 5).
Faixas sombreadas: periodos com algum worker esvaziando.
"""
import csv
import sys
from datetime import datetime


def ler(caminho):
    with open(caminho, newline="", encoding="utf-8") as f:
        linhas = list(csv.DictReader(f))
    if not linhas:
        raise SystemExit(f"CSV vazio: {caminho}")
    t0 = datetime.fromisoformat(linhas[0]["timestamp"])
    t, demanda, ativos, esvaziando, t_erros = [], [], [], [], []
    for r in linhas:
        ts = (datetime.fromisoformat(r["timestamp"]) - t0).total_seconds()
        campos = [r[c] for c in ("queued", "running", "ativos", "esvaziando")]
        if r.get("acao") == "erro":
            # todo erro marca o instante; o do laco vem sem numericos, o de uma acao
            # (remover, retomar_consumo) vem com eles e tambem entra nas curvas
            t_erros.append(ts)
        if any(c in ("", None) for c in campos):
            continue
        t.append(ts)
        demanda.append(int(campos[0]) + int(campos[1]))
        ativos.append(int(campos[2]))
        esvaziando.append(int(campos[3]) > 0)
    if not t:
        raise SystemExit(f"CSV sem linhas com dados: {caminho}")
    return t, demanda, ativos, esvaziando, t_erros


def faixas(t, esvaziando):
    """Intervalos (inicio, fim) em que esvaziando > 0."""
    saida, inicio = [], None
    for i, ativo in enumerate(esvaziando):
        if ativo and inicio is None:
            inicio = t[i]
        elif not ativo and inicio is not None:
            saida.append((inicio, t[i]))
            inicio = None
    if inicio is not None:
        saida.append((inicio, t[-1]))
    return saida


def desenhar(caminho_csv, caminho_png):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    t, demanda, ativos, esvaziando, t_erros = ler(caminho_csv)
    fig, ax1 = plt.subplots(figsize=(10, 5), dpi=120)
    ax1.plot(t, demanda, color="#1f77b4", lw=2, label="Demanda (queued + running)")
    ax1.set_xlabel("Tempo desde o inicio (s)")
    ax1.set_ylabel("Tasks (queued + running)")
    ax1.set_ylim(bottom=0)
    ax2 = ax1.twinx()
    ax2.step(t, ativos, where="post", color="#d62728", lw=2, label="Workers ativos")
    ax2.set_ylabel("Workers ativos")
    ax2.set_ylim(0, 5.5)
    ax2.set_yticks(range(0, 6))
    for k, (a, b) in enumerate(faixas(t, esvaziando)):
        ax1.axvspan(a, b, color="#999999", alpha=0.25, label="Esvaziando" if k == 0 else None)
    for k, te in enumerate(t_erros):
        ax1.axvline(te, color="red", lw=0.8, label="Erro do autoscaler" if k == 0 else None)
    h1, l1 =ax1.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax1.legend(h1 + h2, l1 + l2, loc="upper right")
    ax1.set_title("Autoscaling durante o pico")
    ax1.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(caminho_png)
    plt.close(fig)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    desenhar(sys.argv[1], sys.argv[2])
