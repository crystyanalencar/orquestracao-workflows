# Prints das evidências

Todas as evidências do relatório são prints tirados durante a execução: terminal (comando e
saída) e telas (Airflow e Flower). Ficam em `docs/evidencias/E<n>/`. No E7 há também os dados
brutos do autoscaler (`autoscaler.csv`, `log-autoscaler.txt`), a consulta completa das tasks do
pico (`consulta-pico.txt`) e o gráfico gerado a partir do CSV (`pico.png`).

Telas:

- Airflow: <http://localhost:8080> (usuário `airflow`, senha `airflow`)
- Flower: <http://localhost:5555>, aba **Workers**

| Etapa | Arquivo | O que mostra |
|---|---|---|
| E1 | `E1-terminal.png` | `up` da máquina 1 (rede e volumes criados) e `ps` com tudo `healthy` |
| E2 | `E2-terminal.png` | `up` e `ps` dos 3 workers fixos |
| E2 | `E2-flower-3-workers.png` | Flower: `celery@worker-1`, `-2`, `-3` online |
| E3 | `E3-terminal.png` | despausa pela API, task instances com o worker de cada uma, tabela do `resumo`, contagens no banco de destino |
| E3 | `E3-graph-execucao.png` | Graph da execução agendada, 4 tasks em success |
| E4 | `E4-terminal.png` | `down` dos workers fixos (`Removed`), `ps -a` sem workers, máquina 1 no ar |
| E5 | `E5-terminal.png` | `up --scale airflow-worker=5`, `ps`, tabela ID × nome do container |
| E5 | `E5-flower-5-workers.png` | Flower: 5 workers dinâmicos online |
| E6 | `E6-terminal.png` | `up --scale airflow-worker=2`: 2 `Running`, 3 `Removed`, máquina 1 intacta |
| E6 | `E6-flower-2-workers.png` | Flower: 2 online, os 3 removidos offline |
| E7 | `E7-terminal-antes.png` | `down` dos dinâmicos, `up` do autoscaler, log com `ativos=1`, `docker ps` com 1 worker |
| E7 | `E7-flower-antes.png` | Flower antes do pico: 1 online |
| E7 | `E7-terminal-pico.png` | disparo das 5 execuções e log do autoscaler ao vivo (`acao=subir`, `running=10`) |
| E7 | `E7-flower-pico.png` | Flower no pico: 5 online, 2 tasks ativas em cada |
| E7 | `E7-flower-fim-pico.png` | Flower logo após o pico: 0 ativas, 0 falhas, 0 retries |
| E7 | `E7-terminal-descida.png` | log filtrado (subida e 4 pares esvaziar → remover), consulta do pico (`anomalias = 0`), `docker ps` com 1 worker |
| E7 | `E7-flower-pos-pico.png` | Flower depois do pico: 1 online |
| E7 | `E7-execucoes-pico.png` | Browse > DAG Runs: 5 `pico-*` em success (External Trigger `True`) e a agendada do E3 (`False`) |
| E7 | `E7-graph-pico.png` | Graph de uma execução `pico-*`, 4 tasks em success |

O Flower guarda os workers que já viu, como **offline**, até ser reiniciado. Por isso a lista
cresce de etapa em etapa; isso é esperado e mostra os workers removidos.
