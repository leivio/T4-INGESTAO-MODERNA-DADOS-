# Registro de Contribuições

## Grupo: Trabalho individual

| Membro | Matrícula | Contribuições principais |
|--------|-----------|--------------------------|
| Disraelle Gomes Batista | 2652534 | Trabalho individual, todas as etapas: configuração externalizada (`config/`, `src/config.py`); extração com lotes por `_id`, projection, pooling e retry/backoff (`src/extractor.py`); controle e watermark persistida (`src/control.py`); landing e Bronze com colunas de rastreabilidade, `MERGE` idempotente e quarentena (`src/loader.py`); reconciliação e qualidade (`src/quality.py`); orquestração (`src/pipeline.py`, `jobs/ingestion_job.py`); execução local com Delta (`src/local_backend.py`, `jobs/run_local.py`); testes (`tests/`); 3 execuções de evidência (`docs/evidencias/`); README, `docs/ARQUITETURA.md`, `docs/ETAPAS.md`; criação do secret (`notebooks/00_create_secrets.py`) e remoção da credencial do histórico git; `jobs/bronze_job.py` (reprocessamento landing → Bronze). |

## Detalhamento por commit

> Saída de: `git log --oneline --author="Disraelle"`

```
b3a52a0 Remove URI com credencial de code-samples/create-secret.py
be6e706 Gera PNGs das evidências das 3 execuções
2159172 README final com checklist de entrega
1f375ae Atualiza CONTRIBUICOES.md com os commits
63a7cfd Implementa jobs/bronze_job.py (reprocessamento landing -> Bronze) com teste
73797a2 Registra commits em CONTRIBUICOES.md
52852c2 Pipeline de ingestão sample_mflix -> Bronze (Delta) com evidências
```
