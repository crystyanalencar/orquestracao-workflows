# Prints de tela das evidências

Lista dos prints que entram no relatório. As saídas de terminal são capturadas em arquivo
(`docs/evidencias/E<n>/*.txt`); só as telas abaixo precisam de captura manual.

Como capturar: `Win + Shift + S`, recortar a janela do navegador inteira (com a barra de
endereço visível) e salvar em `Downloads` com o nome indicado. Depois os arquivos são
movidos para `docs/evidencias/E<n>/`.

Telas:

- Airflow: <http://localhost:8080> (usuário `airflow`, senha `airflow`)
- Flower: <http://localhost:5555>, aba **Workers**

| # | Etapa | Momento | Tela | O que precisa aparecer | Arquivo |
|---|---|---|---|---|---|
| P1 | E2 | depois de subir os workers fixos | Flower, Workers | 3 workers `celery@worker-1`, `-2`, `-3` com status **Online** | `E2-flower-3-workers.png` |
| P2 | E3 | depois da execução agendada terminar | Airflow, DAG `marketplace_captura`, aba **Graph** da execução | as 4 tasks verdes (`success`), as 3 capturas lado a lado ligadas ao `resumo` | `E3-graph-execucao.png` |
| P3 | E5 | depois de subir 5 workers dinâmicos | Flower, Workers | 5 workers **Online** | `E5-flower-5-workers.png` |
| P4 | E6 | depois de reduzir para 2 | Flower, Workers | 2 **Online** e 3 **Offline** | `E6-flower-2-workers.png` |
| P0 | E7 | antes do disparo, autoscaler no ar | Flower, Workers | 1 worker **Online** (o que o autoscaler subiu), os anteriores **Offline** | `E7-flower-antes.png` |
| P5 | E7 | no pico (aviso na hora) | Flower, Workers | 5 workers **Online**, com tasks ativas | `E7-flower-pico.png` |
| P6 | E7 | depois do pico (aviso na hora) | Flower, Workers | 1 worker **Online**, os removidos **Offline** | `E7-flower-pos-pico.png` |
| P7 | E7 | depois do pico | Airflow, **Browse > DAG Runs**, filtro `marketplace_captura` | as 5 execuções `pico-*` em **success** | `E7-execucoes-pico.png` |
| P8 | E7 | depois do pico | Airflow, **Graph** de uma execução `pico-*` | as 4 tasks verdes, nenhuma vermelha ou laranja | `E7-graph-pico.png` |

Prints extras (não pedidos no roteiro, mas usados no relatório):

| Etapa | Momento | Tela | Para quê | Arquivo |
|---|---|---|---|---|
| E5 | com 5 workers dinâmicos | terminal, `docker ps` | liga o nome `celery@<id>` do Flower ao container (o hostname do worker dinâmico é o ID do container) | `E5-docker-ps.png` |
| E6 | depois de reduzir para 2 | terminal, `docker ps` | 2 workers e a máquina 1 intacta | `E6-docker-ps.png` |
| E7 | antes do disparo | terminal, `docker ps` | 1 worker e o container do autoscaler | `E7-docker-ps-antes.png` |
| E7 | no pico | terminal, `docker ps` | 5 workers, os 4 novos ainda em `health: starting` | `E7-docker-ps-pico.png` |
| E7 | logo após o pico | Flower, Workers | 5 **Online**, 0 ativas, 0 falhas, tasks distribuídas | `E7-flower-fim-pico.png` |

Observação sobre o P7: as execuções `pico-*` aparecem com **External Trigger = True** (criadas
pela API, como o enunciado pede) e a do E3 com **False** (criada pelo scheduler, pelo cron das 06:00).

Observação: o Flower guarda workers removidos como **Offline** até ser reiniciado; isso é
esperado e mostra a escala descendo.
