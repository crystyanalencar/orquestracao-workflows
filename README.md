# Orquestração de Workflows

Atividades da disciplina de Orquestração de Workflows (Apache Airflow). Cada atividade fica numa
pasta própria e sobe sozinha, sem depender das outras; o `README.md` de cada uma diz como.

| Atividade | O que é |
|---|---|
| [`atividade-01`](atividade-01/) | Pipeline diário de métricas de preço por categoria (FakeStore API → PostgreSQL), com retry e backoff, Dynamic Task Mapping, pool, TaskGroups e gravação idempotente |
| [`atividade-02`](atividade-02/) | Airflow distribuído com CeleryExecutor (scheduler e workers em projetos separados), captura paralela de usuários, produtos e carrinhos, e autoscaler próprio de 1 a 5 workers que esvazia o worker antes de removê-lo |
