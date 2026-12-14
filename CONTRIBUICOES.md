# Registro de Contribuições

## Grupo: Weyne Gabriel (trabalho individual) — Turma T4

| Membro | Matrícula | Contribuições principais |
|--------|-----------|--------------------------|
| Weyne Gabriel | 2653143 | Trabalho individual: arquitetura da solução; pacote `src/mflix_ingestion` (extração com projection/batch/retry, landing em JSON Lines, Bronze com Auto Loader e MERGE só-insert, tabela de controle e watermark, reconciliação e schema drift); jobs e orquestração no Databricks Jobs; notebooks de setup, simulação, inserção de dados, evidências e Silver; testes; documentação (README, ARQUITETURA); execução das 3 cargas obrigatórias e coleta das evidências |

## Detalhamento por commit

> Histórico do fork (`github.com/WeyneG/T4-INGESTAO-MODERNA-DADOS-/commits/main`):

```
5fa3dea  Add files via upload — versão final: evidências das 3 execuções (docs/evidencias), resultados no README, CONTRIBUICOES.md e notebook 99 sem widget
cd425a9  Add files via upload — correção: _id ausente no dump do embedded_movies (FileSource), MERGE null-safe (<=>), consulta de duplicatas do 04_evidencias e notebook 99_resetar_ambiente
2763c12  Add files via upload — pipeline completa: src/mflix_ingestion, config, jobs, notebooks 00–05, testes, README e docs/ARQUITETURA.md
```
