# Decisões de projeto

O porquê de escolhas da Atividade 03 que não cabem no [`README.md`](../README.md). O README traz a
decisão para cada problema da situação problema; aqui fica o raciocínio, inclusive o que foi
descartado.

## Entre os flows trafega o id da coleta, não a data

O enunciado sugere a data de referência como o dado pequeno que passa da coleta para a
indenização, e a primeira versão seguia essa sugestão. A Automation passava o instante em que a
coleta terminou (`{{ flow_run.state.timestamp }}`), a indenização convertia esse instante para o dia
em São Paulo e lia a coleta gravada com essa data. O `start_time` não servia, porque num retry ele
guarda a data da primeira tentativa, enquanto a coleta grava a data do dia em que executou.

A data, porém, não identifica a coleta que disparou a indenização. Uma coleta que começa pouco
antes da meia-noite grava o dia D e termina em D+1; a indenização recebia D+1 e procurava uma coleta
que não existia. E como a gravação substitui o dia inteiro, uma segunda coleta no mesmo dia que
gravasse antes da indenização da primeira fazia essa indenização decidir com os dados da segunda,
gravando na decisão um `coleta_flow_run_id` diferente da run que a disparou.

Cada linha da coleta já guardava o `flow_run_id` da run que a gravou, para a auditoria. A correção
foi a Automation passar esse id (`{{ flow_run.id }}`) no parâmetro `coleta_flow_run_id` e a
indenização ler as linhas com esse `flow_run_id`; o dia vem da própria coleta. O id também é um dado
pequeno, e os dois flows continuam sem se chamar.

Se a run não tem linhas gravadas, porque falhou ou porque outra coleta do mesmo dia substituiu a
gravação, a indenização falha com essa explicação em vez de decidir sobre dados de outra run. O
parâmetro `data_ref` continua disponível para reprocessar um dia à mão, com a última coleta gravada
para a data. Informar os dois parâmetros juntos gera erro, já que não haveria como saber qual deles
deve valer.

Manter a data e registrar o caso da meia-noite como limitação, com reprocessamento manual, foi
considerado e descartado: a mudança no código era pequena e removia o problema.

## Temperatura arredondada antes da regra de suspeito

O município é marcado como suspeito quando as temperaturas das duas fontes diferem mais de 3 °C. O
banco guarda as temperaturas com uma casa decimal (`numeric(4,1)`) e o log as mostra do mesmo jeito,
mas a comparação era feita com o valor bruto das APIs.

Com isso, a decisão podia não bater com o que ficava gravado. Open-Meteo 25,0 °C e OpenWeatherMap
28,04 °C diferem 3,04 e marcavam o município como suspeito, mas o banco guarda 28,0, e quem
consultasse a linha veria uma diferença de 3,0, que não passa da regra. Além disso, a subtração em
`float` erra na borda: 18,1 − 15,1 resulta em 3,0000000000000018, e duas temperaturas com diferença
de 3,0 viravam suspeitas.

A coleta passou a arredondar as duas temperaturas uma única vez, antes da regra, e a usar o valor
arredondado na comparação, no log e no banco. O arredondamento é feito em `Decimal` a partir da
representação em texto do número (`Decimal(str(valor))`), com `ROUND_HALF_UP`, o mesmo critério do
`numeric` do Postgres. Converter direto do `float` não funcionaria, porque 28,05 em binário é
28,0499999… e arredondaria para 28,0. Como a comparação também é feita em `Decimal`, o erro da
subtração desaparece.

`flows/test_coleta.py` cobre esses casos: 25,0 contra 28,04 resulta em `ok` e grava 28,0; 18,1
contra 15,1 resulta em `ok`; 25,0 contra 28,06 resulta em `suspeito`, porque 28,06 vira 28,1; e
28,05 arredonda para 28,1.

## Limite de taxa do OpenWeatherMap obrigatoriamente ativo

As chamadas ao OpenWeatherMap passam pelo limite de taxa `owm-api` do Prefect, para que as 400
chamadas que o `.map` dispararia de uma vez na próxima safra não estourem a cota do plano gratuito.
A task usa `rate_limit(..., strict=True)`, que falha quando o limite não existe; sem o `strict`, o
Prefect só registraria um aviso e seguiria sem limite.

O `strict=True` não trata o caso do limite desativado. Um limite desligado na UI (Concurrency) é
ignorado sem aviso, as chamadas saem todas juntas e o excesso volta com HTTP 429. Para evitar isso,
a coleta verifica o limite antes de disparar as tasks e, se ele estiver inativo, falha com uma
mensagem dizendo como reativar. Falhar nesse ponto não consome cota e evita uma coleta cheia de
falhas que passaria dos 20% e terminaria `Failed` por um motivo que não é o real.

O `deploy.py` já criava ou atualizava o limite pelo nome com
`upsert_global_concurrency_limit_by_name`. No código do Prefect 3.7.6, esse método compara e
atualiza só o número de vagas e a taxa de devolução, sem alterar o campo `active`. Por isso, depois
do upsert, o `deploy.py` lê o limite e o ativa com `update_global_concurrency_limit` quando ele
estiver inativo. Rodar o `deploy.py` deixa o limite como o projeto define, inclusive ativo.

## Regra de alerta provada por teste, não pela run real

A apólice entra em alerta quando a chuva acumulada fica entre o limite e 1,2 × o limite e, ao mesmo
tempo, a previsão dos 7 dias está abaixo de 5 mm. Nas runs de indenização de 10 a 12/12/2026
nenhuma apólice atendeu as duas condições. Numa das coletas de 12/12, por exemplo, quatro
apólices estavam na faixa de chuva (AGR-0001, AGR-0004, AGR-0008 e AGR-0020), mas a previsão
passava de 5 mm em todas, e o resumo de todas as runs registra "0 alertas". As indenizações e a
conferência manual aparecem nas evidências com dados reais; o alerta não aparece.

Forçar um alerta numa run real exigiria alterar o `carteira.csv`, que é o arquivo fornecido e vai
dentro da imagem, ou editar a coleta gravada no banco. Nos dois casos a evidência deixaria de
mostrar a execução real, e por isso a ideia foi descartada.

A decisão de cada apólice fica numa função pura, `decidir()` em `flows/indenizacao.py`, que recebe
a apólice e os dados do município e devolve a decisão sem acessar banco, API ou server do Prefect.
Isso permite testar a regra com casos montados à mão, cobrindo as quatro saídas (indenização,
alerta, conferência manual e sem gatilho), as bordas da faixa de alerta e a precedência da
conferência. Chuva igual ao limite ou igual a 1,2 × o limite gera alerta, e logo acima de 1,2 × o
limite não gera; previsão de exatamente 5 mm tira o alerta, porque a regra pede menos de 5 mm; e
município suspeito vai para conferência mesmo com chuva abaixo do limite.

Os testes usam `unittest`, da biblioteca padrão, para não acrescentar dependência à imagem, e rodam
dentro da imagem dos workers, com o mesmo Python e as mesmas versões da execução real. O print da
saída entra nas evidências como extra, identificado como resultado de dados de teste.
