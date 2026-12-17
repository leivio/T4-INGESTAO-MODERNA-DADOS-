# Evidências de execução

As tabelas abaixo foram exportadas de uma consulta somente leitura em `mflix.control.control_ingestion_log`. Os PNGs são visualizações das linhas retornadas pela consulta; os CSVs contêm os valores correspondentes em formato legível por máquina.

| Cenário | Resultado | Arquivos |
| --- | --- | --- |
| Carga inicial das seis coleções | 77.115 documentos lidos e gravados. São cinco cargas full e a leitura inicial de `comments`, que usa modo incremental com watermark vazia. | [PNG](execucao_01_full_load.png) · [CSV](execucao_01_full_load.csv) |
| Incremental sem novidades | `comments` com 0 lidos, 0 gravados e watermark inalterada. | [PNG](execucao_02_incremental_sem_novidades.png) · [CSV](execucao_02_incremental_sem_novidades.csv) |
| Incremental com dados novos | `comments` com 3 lidos, 3 gravados e watermark avançada. | [PNG](execucao_03_incremental_com_dados.png) · [CSV](execucao_03_incremental_com_dados.csv) |

```sql
SELECT collection, load_type, watermark_inicial, watermark_final,
       qtd_lida_origem, qtd_gravada_destino, status, start_time
FROM mflix.control.control_ingestion_log
WHERE status = 'SUCCESS'
ORDER BY start_time;
```

As três linhas de demonstração incremental foram posteriormente removidas da origem e da Bronze. A evidência representa o evento registrado no log. O diagnóstico posterior encontrou três outros IDs somente na origem, posteriores à watermark verificada naquele momento.

## Quarentena e reconciliação da revisão atual

Teste separado executado em Databricks Serverless no schema `mflix.validacao_t4_7b68ce5e91`, com origem sintética.

| Verificação | Resultado observado |
| --- | --- |
| Carga inicial | 1 documento lido e gravado |
| Reexecução | 0 documentos lidos e gravados; Bronze manteve 1 linha |
| Lote inválido | 1 ocorrência `ID_INVALIDO` na quarentena; execução `FAILED` |
| Watermark no erro | Valor inicial igual ao final |
| Reconciliação acumulada | Métricas preenchidas nas 2 execuções bem-sucedidas |

A validação isolada cobriu o caminho de erro da revisão atual. As três saídas acima registram os cenários históricos exigidos pelo professor.

## Validação final no catálogo principal

Execução dos notebooks `03_ingestao_bronze` e `04_validacao_qualidade` em 17/12/2026. Os registros da rodada ficaram entre 16:57:06 e 16:58:46 UTC. As três cargas históricas permanecem nas evidências anteriores.

| Coleção | Lidos na execução | Novos na Bronze | Origem acumulada | Bronze acumulada | Status |
| --- | ---: | ---: | ---: | ---: | --- |
| movies | 23.539 | 0 | 23.539 | 23.539 | SUCCESS |
| comments | 3 | 3 | 50.329 | 50.329 | SUCCESS |
| users | 185 | 0 | 185 | 185 | SUCCESS |
| theaters | 1.564 | 0 | 1.564 | 1.564 | SUCCESS |
| sessions | 1 | 0 | 1 | 1 | SUCCESS |
| embedded_movies | 1.500 | 0 | 1.500 | 1.500 | SUCCESS |
| **Total** | **26.792** | **3** | **77.118** | **77.118** | |

O log gravou a reconciliação e o arquivo de Landing para as seis coleções. Em todas elas, houve zero IDs ausentes em cada direção, zero chaves nulas e zero pares duplicados. A watermark de `comments` avançou de `2026-12-17T03:27:32.652+00:00` para `2026-12-17T03:29:16.744+00:00`. Os três IDs que estavam pendentes foram absorvidos pela carga incremental regular.
