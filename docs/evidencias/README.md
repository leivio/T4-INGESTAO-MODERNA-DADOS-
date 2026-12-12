# Evidências de execução

Cada execução obrigatória tem dois arquivos com o mesmo nome:

- **`.csv`** — as linhas da `bronze.control_ingestion_log` daquela execução (filtradas pelo `_ingestion_id`), com todas as colunas;
- **`.png`** — o print da mesma consulta no Databricks.

Os CSVs foram gerados pela função `salvar_evidencia` do notebook `notebooks/01_desenvolvimento_evidencias`.

---

## Execução 1 — carga full inicial

`execucao_01_full_load.csv` / `.png` · `_ingestion_id = bba4ede1-4d20-4821-b27d-0adf4da9239f`

- As 6 coleções processadas com `status = SUCCESS`.
- `load_type = full` em `movies`, `users`, `theaters`, `sessions` e `embedded_movies`; `incremental` em `comments`.
- `comments` sem watermark inicial (primeira carga): 50.320 documentos lidos e gravados; `watermark_final = 2026-08-31T05:45:50.889000`.
- `qtd_lida_origem = qtd_gravada_destino` em todas; nenhum `_source_id` nulo ou duplicado.

## Execução 2 — incremental sem novidades

`execucao_02_incremental_sem_novidades.csv` / `.png`

- `comments`: `watermark_inicial` = `watermark_final` da execução 1; `qtd_lida_origem = 0`; `status = SUCCESS`; watermark mantida.
- Coleções full: mesmas contagens da execução 1, sem duplicação (carga do dia regravada).

## Execução 3 — incremental com dados novos

`execucao_03_incremental_com_dados.csv` / `.png` · `_ingestion_id = 33ae4148-bad3-49ef-bde5-38262f6f0c4a`

- Antes da execução, 3 comentários foram inseridos no MongoDB com `date` posterior à watermark
  (`_id`: `6b1d57ad72f2822a5f05867c`, `6b1d57ad72f2822a5f05867d`, `6b1d57ad72f2822a5f05867e`).
- `comments`: 3 lidos, 3 gravados, `status = SUCCESS`.

## Conferência final

`execucao_03_conferencia.png`

- Os 3 `_id` inseridos estão em `bronze.comments`, com o `_ingestion_id` da execução 3 e `_load_type = incremental`.
- `bronze.comments`: 50.323 linhas, 50.323 `_source_id` distintos → **0 duplicados**.
- MongoDB: 50.323 documentos em `comments` → **origem e destino batem**.

## Observação

O CSV da execução 1 foi regenerado a partir da `control_ingestion_log` depois de ter sido sobrescrito por engano
(célula documentada no notebook de desenvolvimento). Como a tabela de controle guarda todas as execuções, nenhuma informação foi perdida.
