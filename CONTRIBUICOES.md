# Registro de Contribuições

## Grupo: Felipe e Zeyck — Turma 04 Eng. Dados Unifor

| Membro | Matrícula | GitHub / git | Contribuições principais |
|--------|-----------|--------------|--------------------------|
| Felipe de Sousa Gomes | 2652945 | `Batman-Ne` · `Felipe Gomes` | Fork e organização do repositório, remoção de credenciais, configuração externalizada (`config/`, `config.py`, `runtime.py`), extração MongoDB → landing (`extractor.py`, `landing.py`, `watermark.py`, `utils.py`, `jobs/ingestion_job.py`), notebooks de secrets/setup/exploração/dados de teste (00, 01, 02, 04), testes de config/watermark/extração/landing, correção do listener de streaming no Serverless, execução no Databricks e evidências (`docs/evidencias/`) |
| Francisco Zeyck dos Santos Macena | 2652819 | `zeyck8` | Tabela de controle e reconciliação de qualidade (`control.py`, `quality.py`), carga Bronze com Auto Loader e MERGE idempotente (`bronze.py`, `pipeline.py`, `jobs/bronze_job.py`), Workflow (`jobs/workflow_mflix_ingestao.json`), notebooks de execução/evidências/reset (03, 05, 06), testes de controle/qualidade, documentação (`README.md`, `docs/ARQUITETURA.md`) |

A integração das duas partes foi feita pelo PR #1 do fork (`parte-bronze-controle` → `main`),
revisado e mergeado por Felipe.

## Detalhamento por commit

### Felipe de Sousa Gomes
`git log --oneline --no-merges --author="Felipe Gomes"` e `--author="Batman-Ne"`
```
6985d95 Adiciona evidências das 3 execuções obrigatórias
f24f622 Corrige falha do listener de streaming no Serverless em reexecuções
a97cbd6 Adiciona testes de config, watermark, extração e landing
0c9ea3a Adiciona notebooks de secrets, setup, exploração e dados de teste
6819775 Implementa extração MongoDB -> landing com watermark composta e retry (R2/R3)
2b9046b Adiciona configuração externalizada da pipeline (R1)
6420ea4 Remove credenciais expostas e notebook antigo
c154b4c Commit de download de arquivos
e867c0d Merge pull request #1 from Batman-Ne/parte-bronze-controle
```

### Francisco Zeyck dos Santos Macena
`git log --oneline --no-merges --author="zeyck8"`
```
93db0f4 Documenta arquitetura, decisões técnicas e como executar
381b56d Adiciona notebooks de execução, evidências, reset e workflow
43a362a Implementa carga Bronze com Auto Loader e MERGE idempotente (R3/R4/R6/R7)
7ea431c Implementa tabela de controle e reconciliação de qualidade (R5/R8)
```
