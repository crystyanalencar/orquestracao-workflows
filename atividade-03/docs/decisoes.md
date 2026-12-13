# Decisões de projeto

Este arquivo conta como a Atividade 03 foi tomando forma: o que testei, o que deu errado, o que
questionei e o que escolhi em cada ponto. O [`README.md`](../README.md) diz o que foi feito para
cada problema da situação problema; aqui fica o caminho até lá, inclusive o que deixei de lado.

## Ponto de partida

Parti da estrutura do laboratório do Encontro 05, em que o código dos flows vai dentro da imagem do
worker, e montei dois projetos Docker Compose: um para o scheduler (Postgres e server do Prefect) e
outro para os workers. Assim o scheduler só orquestra, os workers só executam, e os workers podem
rodar em outra máquina, que é o que a diretoria pede ao não querer depender de um notebook.

Para guardar o resultado de cada dia, comparei três opções: um volume Docker, as Variables do
Prefect e um banco. O volume só funciona com todos os workers na mesma máquina. As Variables aceitam
no máximo 5.000 caracteres, o que já ficaria apertado para 20 municípios e 40 apólices e não
comportaria os 400 municípios da próxima safra. Fiquei com o Postgres, que já estava no ambiente por
causa do Prefect, num banco separado, o `calango`, para os dados do negócio não se misturarem com as
tabelas internas do Prefect. A auditoria virou uma consulta SQL, sem nenhum serviço a mais.

As credenciais ficaram em Secret Blocks: a chave do OpenWeatherMap, como o enunciado exige, e também
a URL do banco `calango`. Essa segunda escolha veio de uma conversa em aula com o professor. A
alternativa óbvia era uma variável de ambiente no compose dos workers, mas ela obrigaria a configurar
cada máquina que rodasse um worker; no Secret Block, a URL fica no server e qualquer worker do pool
já encontra. Descartei o `SqlAlchemyConnector` do `prefect-sqlalchemy`, que traria o SQLAlchemy
inteiro para meia dúzia de INSERTs. Os dois blocos são gravados pelo `criar_secret.py` a partir de
variáveis de ambiente, para cada pessoa, inclusive quem for avaliar, usar a própria chave sem ela
passar por nenhum arquivo.

## Primeiras coletas

Numa das primeiras coletas, rodada às 22:07, o log mostrou 01:07. O container roda em UTC, e se a
data de referência viesse do relógio dele, essa coleta seria gravada como sendo do dia seguinte.
Passei a calcular a data no fuso de São Paulo, de forma explícita no código. Pensei em definir
`ENV TZ` no Dockerfile, mas preferi não deixar a regra dependendo do ambiente, porque ela se
perderia se o flow rodasse em outra imagem. A imagem do Prefect já traz a base de fusos horários, e
não precisei acrescentar o `tzdata`.

Montando a coleta, apareceram situações que o enunciado não define:

- Quando só uma das fontes falha para um município, considero o município inteiro com falha. Sem as
  duas temperaturas não há conferência, e é a conferência que protege contra o pagamento indevido.
  Isso também faz uma chave inválida do OpenWeatherMap derrubar a coleta, que é o cenário de falha
  pedido nas evidências.
- O Open-Meteo às vezes devolve dias sem dado de chuva. Contar esses dias como zero subestimaria a
  chuva e poderia pagar indenização indevida, o mesmo problema da estação com defeito. Por isso o
  município fica suspeito quando falta algum dia.
- A separação entre os 30 dias passados e os 7 de previsão é feita pela posição na resposta da API.
  A coleta confere se vieram os 37 dias e se hoje está na posição esperada; se não, o município
  falha, em vez de somar chuva do período errado.

Na gravação, defini que gravar um dia substitui o resultado inteiro daquela data, apagando e
inserindo na mesma transação, para que rodar de novo não duplique nada. Duas gravações do mesmo dia
ao mesmo tempo, porém, colidiriam na chave primária, porque o `DELETE` de uma não enxerga as linhas
ainda não confirmadas da outra; um `pg_advisory_xact_lock` por tabela e data faz a segunda esperar a
primeira. As tabelas são criadas pelo código, com `CREATE TABLE IF NOT EXISTS`, porque o `init-db`
do Postgres só roda na criação do volume. E uma coleta que termina `Failed` não grava nada, para não
apagar o último resultado bom do dia.

O enunciado avisa que o erro do `raise_for_status()` traz a URL com a chave. Usei o `httpx`, que se
comporta igual, e tratei o erro: a mensagem diz a fonte, o município e o código HTTP, e a exceção
original é descartada (`from None`) para não aparecer no traceback. Encontrei ainda um vazamento que
o enunciado não cita: em nível INFO o próprio `httpx` registra cada requisição com a URL inteira.
Fixei o log dele em WARNING no código da coleta.

## Ligando a coleta à indenização

Criei a Automation no `deploy.py`, e não pela UI, para ela ficar no repositório e ser reproduzida com
um comando. O gatilho escuta só as runs concluídas do deployment da coleta, então uma execução
avulsa do flow, rodada para teste, não dispara a indenização. Ao rodar o `deploy.py` de novo, a
Automation nova é criada antes de a antiga ser apagada, e se algo falhar no meio a anterior continua
valendo. O `deploy.py` também se recusa a rodar fora da imagem dos workers: o caminho do código fica
gravado no deployment, e um caminho da minha máquina só daria erro na primeira execução.

Comecei passando a data de referência, como o enunciado sugere. A primeira versão usava o horário de
início da run; uma revisão de código que pedi mostrou que, num retry, esse horário continua sendo o
da primeira tentativa, enquanto a coleta grava a data do dia em que de fato rodou. Troquei pelo
instante em que a coleta terminou. Essa decisão mudou de novo mais adiante.

Para provar que uma coleta com falha não dispara nada, gravei uma chave inválida no Secret Block e
rodei a coleta (run `cherry-axolotl`): todos os municípios falharam com HTTP 401, sem a URL nem a
chave no log, a coleta terminou `Failed` e nenhuma indenização foi criada. Depois regravei a chave
real.

## Execuções agendadas

Na coleta agendada de 11/12, o Open-Meteo deu timeout para Januária/MG. O retry agendou uma nova
tentativa em 10 segundos, ela respondeu, e a run terminou `Completed`. Foi a prova de que uma falha
pontual não derruba o município nem o dia, sem precisar simular nada.

Em 12/12 a máquina estava desligada às 06:00. A coleta ficou `Late` e rodou às 12:01, assim que a
pilha subiu, e disparou a indenização do dia. Depois reproduzi o mesmo comportamento de propósito,
parando o worker antes do horário de uma run. Nada se perde, só atrasa. O limite disso, um dia
inteiro sem a pilha no ar, ficou registrado nas Limitações do README.

## Revisão como especialista em Prefect

Com tudo funcionando, quis saber o que um especialista em Prefect apontaria no projeto. O ponto mais
sério foi a escala. O executor padrão do Prefect não limita quantas tasks rodam ao mesmo tempo, então
os 400 municípios da próxima safra virariam 400 chamadas simultâneas ao OpenWeatherMap, cujo plano
gratuito aceita cerca de 60 por minuto. O excesso voltaria com HTTP 429, os retries (perto de 100
segundos somados) não cobririam uma fila de vários minutos, a coleta passaria dos 20% de falhas e
terminaria `Failed`.

Optei por um limite global do Prefect, o `owm-api`, com 5 vagas e 0,8 vaga devolvida por segundo:
no máximo 53 chamadas no primeiro minuto e 48 por minuto depois, sempre abaixo da cota. Cada
chamada, inclusive as novas tentativas, espera uma vaga antes de sair. A coleta de 20 municípios
passou de 5 para 31 segundos, e 400 municípios devem ficar em torno de 10 minutos, bem antes do
expediente. Com um plano pago, basta mudar dois números no `deploy.py`. O Open-Meteo ficou sem
limite, porque o plano gratuito dele aceita 600 chamadas por minuto. Usei `rate_limit(...,
strict=True)` para que, se o limite não existir, a coleta falhe em vez de seguir sem limite com só
um aviso.

A mesma revisão levantou dois pontos que deixei como limitação, e não como código: o server e o
Postgres são instância única, e uma coleta com falha não avisa ninguém. Os dois estão no README.

## O alerta que não apareceu

Em nenhuma run real houve alerta. Ele exige chuva entre o limite e 1,2 vez o limite e, ao mesmo
tempo, previsão de menos de 5 mm para os 7 dias. Entre 10 e 12/12 houve apólices na faixa de chuva,
mas a previsão passava de 5 mm em todas, e todas as indenizações registram "0 alertas".

Minha primeira ideia foi forçar um alerta para ter o print. A recomendação que recebi foi não fazer:
seria preciso alterar o `carteira.csv`, que é o arquivo fornecido, ou editar a coleta gravada no
banco, e nos dois casos a evidência deixaria de mostrar uma execução real. Concordei.

A saída foi provar a regra por teste. A decisão de cada apólice está numa função que não depende de
banco, API nem server, a `decidir()` em `flows/indenizacao.py`, e consegui testá-la com casos
montados à mão: as quatro decisões possíveis, as bordas da faixa (chuva igual ao limite ou a 1,2 vez
o limite gera alerta, logo acima não gera, e previsão de exatamente 5 mm tira o alerta, porque a
regra pede menos de 5 mm) e a precedência da conferência, em que um município suspeito vai para
conferência mesmo com chuva abaixo do limite. Usei o `unittest`, da biblioteca padrão, para não
acrescentar dependência, e os testes rodam dentro da imagem dos workers.

## Revisão de código final e correções

Antes de entregar, pedi uma revisão de código mais profunda. Ela trouxe três problemas, e decidi
corrigir os três em vez de documentá-los como limitação.

O primeiro era a data entre os flows. Mesmo com o instante de término, a data não identifica qual
coleta disparou a indenização. Uma coleta que começa pouco antes da meia-noite grava o dia D e
termina em D+1, e a indenização procurava uma coleta de D+1 que não existia. E como a gravação
substitui o dia inteiro, uma segunda coleta no mesmo dia poderia fazer a indenização da primeira
decidir com os dados da segunda. Cada linha da coleta já guardava o id da run que a gravou, por
causa da auditoria, então passei a mandar esse id pela Automation (`{{ flow_run.id }}`), e a
indenização lê exatamente as linhas daquela coleta. O id também é um dado pequeno, e os flows
continuam sem se chamar. Se a coleta não tiver linhas, a indenização falha explicando o motivo. A
data continua aceita para reprocessar um dia à mão, e informar os dois juntos é erro.

O segundo era a regra de 3 °C. Ela comparava os valores brutos das APIs, mas o banco e o log mostram
uma casa decimal. Com 25,0 °C e 28,04 °C, o município saía suspeito pela diferença de 3,04, mas o
banco grava 28,0, e quem consultasse a linha veria 3,0, que não passa da regra. Além disso, em
Python 18,1 − 15,1 dá 3,0000000000000018. Passei a arredondar as duas temperaturas uma vez, antes da
regra, em `Decimal` e a partir do número escrito como texto (o 28,05 em binário é 28,0499999… e
arredondaria para baixo), com o mesmo critério do Postgres, e a usar esse valor na comparação, no
log e no banco. Os casos ficaram em `flows/test_coleta.py`.

O terceiro era o limite de taxa desligado. O `strict=True` só pega o limite inexistente; um limite
desativado na UI é ignorado sem aviso, e as chamadas sairiam todas de uma vez. A coleta agora
confere se o limite está ativo antes de disparar as tasks e falha dizendo como reativar, sem gastar
cota. E, lendo o código do Prefect 3.7.6, vi que o método que o `deploy.py` usa para criar ou
atualizar o limite não mexe no campo que diz se ele está ativo. Acrescentei a reativação no
`deploy.py`.

Depois das correções, refiz a coleta e os prints. A run de indenização passou a mostrar no
parâmetro `coleta_flow_run_id` o mesmo id da coleta que a disparou.

## Teste numa máquina limpa

Por último, quis saber se alguém que clonasse o repositório numa máquina qualquer conseguiria rodar
o projeto só seguindo o README. Rodei o teste numa máquina virtual separada, sem nada do meu
ambiente: o projeto subiu, os testes passaram, a coleta disparou a indenização com o id certo, o
cenário de chave inválida se comportou como esperado, e a chave não apareceu em nenhum log. O teste
apontou quatro detalhes de README que ajustei: o `prefect-init` só aparece com `docker compose ps
-a`, a consulta de auditoria passou a usar a data de hoje em vez de uma data fixa, faltava avisar que
as tabelas só existem depois da primeira coleta, e o pedido da chave no terminal não mostrava
mensagem.
