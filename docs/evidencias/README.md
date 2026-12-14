# Evidências

Prints das execuções no Databricks (workspace trial serverless, `origem.modo: arquivo`).
As tabelas vêm do `notebooks/04_evidencias`.

| Arquivo | Conteúdo |
|---|---|
| `job_tasks.png` | Job `trabalho_final_ingestao_mflix` com as 3 tasks: extração → Bronze (`If all done`) → Silver |
| `dump_conferencia.png` | `02_preparar_simulacao`: as 6 coleções encontradas no dump e suas contagens |
| `job_runs.png` | Execução 1 do Job concluída (`Succeeded`, 3 tasks verdes) |
| `execucao_01_full_load.png` | Execução 1: 6 coleções `full`, `SUCCESS`, watermark gravada em `comments` e `movies` |
| `bronze_sem_duplicatas.png` | Bronze após a Execução 1: linhas = `_source_id` distintos, 0 duplicatas, 0 em quarentena |
| `rastreabilidade_r4.png` | Colunas de rastreabilidade (R4) e partição `_ingestion_date` |
| `projection_campos_sensiveis.png` | `password`, `jwt` e `plot_embedding` ausentes da Bronze (projection na origem) |
| `job_runs_execucao_02.png` | Runs do Job: Execução 2 com o parâmetro `colecoes = comments,movies` |
| `execucao_02_incremental_sem_novidades.png` | Execução 2: `comments`/`movies` `incremental`, `qtd_lida_origem = 0`, `SUCCESS` |
| `job_runs_todas_execucoes.png` | Runs do Job: as 3 execuções (todas, `comments,movies`, `comments`) com `Succeeded`. O run das 11:25 foi um teste anterior ao reset do ambiente |
| `execucao_03_insercao_comentarios.png` | `03_inserir_comentarios`: 3 comentários novos na origem com `date` posterior à watermark |
| `execucao_03_incremental_com_dados.png` | Execução 3: `comments` `incremental`, `qtd_lida_origem = 3`, watermark avançou de 2018-08-14 para 2026-12-12, `SUCCESS` |
| `execucao_03_bronze_novos_registros.png` | Os 3 comentários novos na Bronze (`_load_type = incremental`, arquivo de origem na landing) |
| `bronze_apos_execucao_03.png` | Bronze após as 3 execuções: `comments` com 50307 linhas = 50307 `_source_id` distintos, nada duplicado |
