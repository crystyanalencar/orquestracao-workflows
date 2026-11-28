-- Evidencia do pico: uso: docker exec -i airflow-postgres psql -U airflow < scripts/consulta_pico.sql
-- 1) Cada task instance dos runs do pico.
SELECT run_id, task_id, state, try_number, hostname, start_date, end_date
FROM task_instance
WHERE dag_id = 'marketplace_captura' AND run_id LIKE 'pico-%'
ORDER BY run_id, start_date, task_id;

-- 2) Resumo: tasks que nao terminaram em success na primeira tentativa (esperado: 0).
SELECT count(*) FILTER (WHERE state IS DISTINCT FROM 'success' OR try_number > 1) AS anomalias,
       count(*) AS total
FROM task_instance
WHERE dag_id = 'marketplace_captura' AND run_id LIKE 'pico-%';
