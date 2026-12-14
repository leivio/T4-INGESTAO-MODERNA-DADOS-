# Arquitetura — Ingestão sample_mflix

Arquitetura **real** implementada neste repositório.

---

## Diagrama da solução

```mermaid
flowchart LR
    subgraph ORIGEM
        M[("MongoDB<br/>sample_mflix<br/>6 coleções")]
        D[["Dump Extended JSON<br/>(volume dump_sample_mflix)<br/>modo arquivo"]]
    end

    subgraph JOB["Databricks Job: trabalho_final_ingestao_mflix (serverless)"]
        direction TB
        T1["Task 1 · jobs/ingestion_job<br/>pymongo · projection · batch_size<br/>retry com backoff"]
        T2["Task 2 · jobs/bronze_job<br/>Auto Loader (cloudFiles)<br/>availableNow + checkpoint<br/>run_if = ALL_DONE"]
        T3["Task 3 · notebooks/05_silver_movies<br/>(bônus)"]
        T1 --> T2 --> T3
    end

    subgraph UC["Unity Catalog — catálogo trabalho_mflix"]
        direction TB
        L["landing.mflix (volume)<br/>&lt;colecao&gt;/*.jsonl"]
        B[("bronze.&lt;colecao&gt;<br/>Delta · append-only<br/>partição _ingestion_date")]
        C[("bronze.control_ingestion_log")]
        S[("bronze.control_schema_history")]
        SV[("silver.movies · movie_genres<br/>movie_cast · comments")]
    end

    M -->|"find($gt watermark)"| T1
    D -.->|"mesmo código (FileSource)"| T1
    T1 -->|"JSON Lines ≤ 10 mil docs/arquivo"| L
    T1 -->|"status EXTRACTED<br/>watermark_final"| C
    L --> T2
    T2 -->|"MERGE só-insert<br/>(_source_id, _record_hash)"| B
    T2 -->|"reconciliação → SUCCESS / PARTIAL / FAILED"| C
    T2 -->|"schema_of_json_agg"| S
    C -->|"última watermark SUCCESS/PARTIAL"| T1
    B --> T3 --> SV
```

---

## Camadas

### Landing
- Volume: `trabalho_mflix.landing.mflix`
- Um diretório por coleção; arquivos depositados pelo `ingestion_job`
- Nomenclatura: `<collection>/<collection>_<AAAAMMDDTHHMMSS>_<ingestion_id>_<full|incremental>_part<NNNN>.jsonl`
  - o nome carrega `_ingestion_id`, `_load_type` e a data, que a Bronze extrai do caminho do arquivo
- Até `docs_por_arquivo` (10.000) documentos por arquivo: `comments` vira 6 arquivos, `movies` 3, as pequenas 1
- Escrita atômica: grava `*.jsonl.tmp` e renomeia; o Auto Loader só enxerga `*.jsonl`
- Checkpoints do Auto Loader em `landing.mflix/_checkpoints/<collection>`

### Bronze
- Tabelas Delta: `trabalho_mflix.bronze.<collection>` (uma por coleção, mesmo DDL para todas)
- Append-only: o MERGE só tem `WHEN NOT MATCHED THEN INSERT`, nada é atualizado ou apagado
- Particionada por `_ingestion_date`; `optimizeWrite` e `autoCompact` ligados
- Colunas: `_source_id`, `payload` (documento original em JSON), `_record_hash`, `_collection`,
  `_ingestion_id`, `_ingestion_timestamp`, `_source_path`, `_load_type`, `_ingestion_date`,
  `_source_file`, `_quarantine_reason`

### Control
- `trabalho_mflix.bronze.control_ingestion_log`: uma linha por execução por coleção
- `trabalho_mflix.bronze.control_schema_history`: schema inferido de cada lote (detecção de drift)

### Silver (bônus)
- `silver.movies` (versão mais recente de cada filme, schema explícito, structs achatadas),
  `silver.movie_genres`, `silver.movie_cast`, `silver.comments`

---

## Decisões técnicas

**Formato dos arquivos na landing:**
```
Decisão: JSON Lines (um documento por linha), UTF-8, tipos BSON convertidos (ObjectId -> string,
         Date -> ISO-8601, Decimal128 -> string).
Justificativa: preserva a estrutura aninhada dos documentos (arrays, subdocumentos, GeoJSON) sem
         impor schema na extração; é append-friendly, legível para auditoria e lido linha a linha pelo
         Auto Loader. Parquet exigiria um schema fixo já na extração, o que é justamente o problema de
         uma origem heterogênea como movies.
```

**Trigger do job Bronze:**
```
Decisão: task agendada no mesmo Job, logo depois da extração, com Auto Loader em trigger(availableNow=True).
Justificativa: a extração e a carga ficam no mesmo run (o run_id liga as duas), o cluster não fica
         ligado esperando arquivo e o checkpoint garante que só arquivos novos são lidos. A task roda
         com run_if = ALL_DONE: se uma coleção falha na extração, as outras ainda chegam na Bronze.
         Um gatilho file_arrived funcionaria igual, já que o código é o mesmo; não foi usado porque
         dispararia uma vez por coleção durante a extração.
```

**Estratégia de idempotência na Bronze:**
```
Decisão: três camadas
  1) watermark estrita ($gt) persistida no control log — só avança com status SUCCESS/PARTIAL;
  2) checkpoint do Auto Loader — cada arquivo da landing é processado uma única vez;
  3) foreachBatch com dropDuplicates + MERGE só-insert na chave (_source_id, _record_hash).
Justificativa: rodar duas vezes a mesma carga não grava nada novo (qtd_gravada_destino = 0 e
         qtd_duplicados_ignorados = qtd_landing). Se a Bronze falhar depois da extração, a watermark
         não avança, a próxima extração relê o mesmo intervalo e o MERGE descarta o que já existe.
         Um documento que mudou na origem tem outro hash e entra como nova versão (histórico preservado).
```

**Tratamento de schema drift:**
```
Decisão: a Bronze guarda o documento inteiro em `payload` (STRING com o JSON original) e as colunas
         de controle à parte. A cada execução o schema do lote é inferido com schema_of_json_agg e
         gravado em control_schema_history com os campos novos/ausentes em relação ao anterior.
         JSON inválido ou sem _id não é descartado: entra com _quarantine_reason preenchido e conta
         no qtd_source_id_nulo (status PARTIAL).
Justificativa: movies tem campos opcionais e tipos que variam (imdb.rating às vezes é ""). Com o
         payload bruto, nenhum campo novo ou tipo divergente quebra a carga nem é perdido; o schema
         é aplicado na Silver (schema explícito + try_cast). O histórico de schema torna o drift
         visível em vez de silencioso.
```

**Modos de carga por coleção:**

| Coleção | Modo | Watermark field | Justificativa |
|---|---|---|---|
| movies | incremental | `lastupdated` (string) | ~23 mil docs grandes. `lastupdated` é string `AAAA-MM-DD HH:MM:SS[.f]`, cuja ordem alfabética é a cronológica, então `$gt` em string funciona |
| comments | incremental | `date` (BSON Date) | maior coleção (~50 mil) e a única que cresce; `date` é o watermark ideal |
| users | full | — | ~185 docs, sem campo de alteração; `password` excluído na projection |
| theaters | full | — | ~1,5 mil docs de referência, sem campo de alteração |
| sessions | full | — | 1 documento; `jwt` excluído na projection |
| embedded_movies | full | — | ~3,5 mil docs; `plot_embedding` (1536 floats ≈ 12 KB/doc) excluído na projection |

A primeira execução de uma coleção incremental (sem watermark no controle) é feita como **full**.

---

## Reconciliação e status (R8)

| Verificação | Como é medida | Limiar | Resultado se ultrapassar |
|---|---|---|---|
| origem × landing | `qtd_lida_origem` × linhas nos arquivos desta execução | 0 | `FAILED` |
| landing × Bronze | `qtd_gravada_destino` + `qtd_duplicados_ignorados` = `qtd_landing` | — | informativo |
| `_source_id` nulo | `qtd_source_id_nulo`, `pct_source_id_nulo` | 0 | `PARTIAL` |
| duplicidade no lote | `_source_id` não nulos − distintos | 0 | `PARTIAL` |
| acumulada | `count_documents` na origem × `_source_id` distintos na Bronze | 1% (`limiar_divergencia_pct`) | `PARTIAL` |

Erro na extração ou exceção no Auto Loader também resultam em `FAILED`, com a mensagem em `mensagem_erro`.
