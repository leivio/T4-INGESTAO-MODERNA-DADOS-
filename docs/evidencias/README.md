# Evidências de execução

Execuções no Databricks (Serverless), em 2026-12-17. Cada execução tem o print e a saída de query
sobre a `control_ingestion_log`.

| Execução | Print | Saída de query / análise |
|---|---|---|
| 1. Carga full inicial (6 coleções) | [execucao_01_full_load.png](execucao_01_full_load.png) | [execucao_01_full_load.md](execucao_01_full_load.md) |
| 2. Incremental sem novidades | [execucao_02_incremental_sem_novidades.png](execucao_02_incremental_sem_novidades.png) | [execucao_02_incremental_sem_novidades.md](execucao_02_incremental_sem_novidades.md) (+ idempotência e tratamento de falha) |
| 3. Incremental com dados novos | [execucao_03_incremental_com_dados.png](execucao_03_incremental_com_dados.png) | [execucao_03_incremental_com_dados.md](execucao_03_incremental_com_dados.md) (+ registros ingeridos) |

Complementares:
- [control_ingestion_log_completo.md](control_ingestion_log_completo.md): histórico completo do log.
- [control_ingestion_log.md](control_ingestion_log.md): Execução 1 com todas as métricas de reconciliação.
- `control_ingestion_log.png` / `control_ingestion_log_02.png`: Execução 1 no notebook 03 (contagens e métricas de qualidade).
- `control_ingestion_log__comments_incremental*.png`: execução incremental sem novidades no notebook 03 (log mostra "stream não iniciado").
