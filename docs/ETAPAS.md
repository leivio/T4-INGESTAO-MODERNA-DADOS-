# Plano por etapas

Cada etapa termina com algo verificável. Marque `[x]` ao concluir.

- [x] **Etapa 1 — Fundação (R1)**: `src/config.py`, `config/*`, `notebooks/00_create_secrets.py`
- [x] **Etapa 2 — Extração (R1, R2)**: `src/extractor.py` (cursor em lotes, projection, pooling, retry/backoff)
- [x] **Etapa 3 — Controle (R3, R5)**: `src/control.py` (DDL do log, watermark persistida)
- [x] **Etapa 4 — Load/Landing (R4, R6)**: `src/loader.py` (colunas de rastreabilidade, landing, schema R7)
- [x] **Etapa 5 — Bronze + idempotência (R3, R6, R7)**: `jobs/bronze_job.py`, quarentena/rescue
- [x] **Etapa 6 — Qualidade (R8)**: `src/quality.py`, limiares no YAML
- [x] **Etapa 7 — Orquestração dos jobs**: `jobs/ingestion_job.py` ligando tudo
- [x] **Etapa 8 — Evidências**: 3 execuções em `notebooks/01_execucoes_evidencia.py` + prints em `docs/evidencias/`
- [~] **Etapa 9 — Documentação**: README, `ARQUITETURA.md`, `CONTRIBUICOES.md`
- [~] **Etapa 10 — Bônus (opcional)**: testes unitários feitos (`tests/`); Silver, observabilidade, data contract pendentes

Notas: Etapa 8 executada com `jobs/run_local.py` (Delta local via `deltalake`); evidências em texto em `docs/evidencias/`. PNGs e execução no Databricks ficam a cargo do grupo. Etapa 9: README/ARQUITETURA preenchidos; CONTRIBUICOES.md depende dos dados do grupo.
