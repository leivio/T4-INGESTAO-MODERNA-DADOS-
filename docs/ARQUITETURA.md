# Arquitetura — Ingestão sample_mflix → Bronze

## Diagrama da solução

```mermaid
flowchart LR
    subgraph ORIGEM["Origem"]
        M[("MongoDB<br/>sample_mflix<br/>6 coleções")]
    end

    subgraph CFG["Configuração (Git)"]
        Y["config/pipeline_config.yaml<br/>config/collections.json"]
        S["Databricks Secret Scope<br/>conn-db / cnn-mongodb-sampleflix"]
    end

    subgraph DBX["Databricks — Unity Catalog"]
        direction TB
        subgraph J1["Task 1 · jobs/ingestion_job"]
            E["MongoExtractor<br/>pool · batchSize · projection<br/>sort (wm,_id) · retry+retomada"]
            W["LandingWriter<br/>JSONL 25k linhas/arquivo<br/>staging → publish atômico"]
            E --> W
        end
        subgraph LAND["Volume landing.mflix"]
            ST["_staging/&lt;run&gt;/…"]
            L["&lt;db&gt;/&lt;coll&gt;/&lt;YYYY-MM-DD&gt;/&lt;run_id&gt;__&lt;load_type&gt;/part-*.jsonl"]
            MF["_manifests/&lt;db&gt;/&lt;coll&gt;/&lt;run_id&gt;.json"]
        end
        subgraph J2["Task 2 · jobs/bronze_job"]
            A["Auto Loader (cloudFiles)<br/>availableNow · schemaLocation<br/>schemaEvolutionMode=rescue"]
            T["+ colunas R4<br/>_record_hash (sha256)"]
            MG["foreachBatch<br/>MERGE insert-only<br/>(_source_id, _record_hash)"]
            Q["QualityChecker (R8)<br/>reconciliação · nulos · duplicidade"]
            A --> T --> MG --> Q
        end
        B[("bronze.mflix_&lt;collection&gt;<br/>Delta · partição _ingestion_date")]
        C[("bronze.control_ingestion_log")]
        CK[("Volume bronze.pipeline_state<br/>checkpoints · schemas")]
    end

    Y -.-> E
    S -.-> E
    M -->|"find() em lotes"| E
    W --> ST -->|"publish"| L
    W --> MF
    L --> A
    A <--> CK
    MG --> B
    MF --> Q
    Q -->|"1 linha por coleção/execução"| C
    C -.->|"watermark_final da última<br/>SUCCESS/PARTIAL"| E
```

## Camadas e nomenclatura

| Camada | Objeto | Padrão |
|---|---|---|
| Landing | Volume UC | `/Volumes/<catalog>/landing/mflix/<database>/<collection>/<YYYY-MM-DD>/<run_id>__<load_type>/part-NNNNN.jsonl` |
| Manifestos | Volume UC | `/Volumes/<catalog>/landing/mflix/_manifests/<database>/<collection>/<run_id>.json` (processados vão para `processed/`) |
| Estado | Volume UC | `/Volumes/<catalog>/bronze/pipeline_state/{checkpoints,schemas}/<database>/<collection>` |
| Bronze | Tabela Delta gerenciada | `<catalog>.bronze.mflix_<collection>` particionada por `_ingestion_date` |
| Controle | Tabela Delta | `<catalog>.bronze.control_ingestion_log` |

Convenções: `snake_case`; prefixo `mflix_` identifica a origem dentro do schema `bronze`; colunas técnicas começam com `_` e as de negócio mantêm o nome original da origem.

## Decisões técnicas

**Formato dos arquivos na landing**
```
Decisão: JSON Lines (1 documento por linha), arquivos de até 25.000 documentos.
Justificativa: JSON preserva a estrutura aninhada/heterogênea do MongoDB sem impor schema
na extração; JSONL é splitável e lido nativamente pelo Auto Loader. O limite por arquivo
evita tanto small files (o exemplo inicial gravava 1 arquivo por documento) quanto
arquivos gigantes. Tipos BSON são convertidos sem perda (ObjectId→hex, Date→ISO-8601 UTC,
Decimal128→string).
```

**Trigger do job Bronze**
```
Decisão: scheduled (Workflow com 2 tasks) + Auto Loader com trigger availableNow.
Justificativa: a origem é batch (watermark), então streaming contínuo desperdiçaria
cluster. availableNow processa só arquivos novos (checkpoint) e encerra. A task Bronze
depende da extração (run_if=ALL_DONE: consolida o que foi publicado mesmo se uma coleção falhar).
Alternativa: um job Bronze separado com trigger file_arrived no Volume da landing. Isso desacopla
ainda mais as etapas, mas como a extração já é agendada, encadear as tasks é mais simples de operar.
```

**Estratégia de idempotência na Bronze**
```
Decisão: 3 camadas -
  1) watermark composta (campo, _id) persistida na control_ingestion_log: a origem não é relida;
  2) checkpoint do Auto Loader: cada arquivo é processado exatamente uma vez;
  3) MERGE insert-only por (_source_id, _record_hash): se o mesmo dado chegar de novo
     (full load repetido, retry, reprocessamento) nada é inserido.
Justificativa: a Bronze continua append-only (nunca UPDATE/DELETE); uma versão nova de um
documento (hash diferente) entra como nova linha, preservando o histórico para a Silver.
Prova: rodar 2x seguidas → 2ª execução com qtd_gravada_destino = 0 e
qtd_ignorada_idempotencia = qtd_lida_origem.
```

**Tratamento de schema drift**
```
Decisão: Auto Loader com schema inferido uma vez e persistido (schemaLocation),
cloudFiles.inferColumnTypes=true e schemaEvolutionMode=rescue.
Justificativa: colunas tipadas (structs/arrays) facilitam a Silver e o consumo,
e o modo rescue nunca derruba o pipeline: campo novo, tipo divergente ou valor
não convertível vai para _rescued_data (JSON com o valor original) - nada é
descartado silenciosamente. Alternativa avaliada: guardar o documento inteiro como
string/VARIANT; é 100% à prova de drift, mas empurra todo o parsing para a Silver e dificulta
consultas. Detalhes no README.
```

**Modos de carga por coleção**

| Coleção | Modo | Watermark field | Justificativa |
|---|---|---|---|
| movies | incremental | `lastupdated` (string) | ~21k docs; string em formato fixo → ordem lexicográfica = cronológica (validado no notebook 02) |
| comments | incremental | `date` (ISODate) | maior volume; ISODate nativo, carga incremental natural |
| users | full | — | ~185 docs; dimensão; `password` excluído por projection |
| theaters | full | — | ~1.5k docs, estável; GeoJSON preservado como struct/array |
| sessions | full | — | pode estar vazia (tratada sem erro); `jwt` excluído por projection |
| embedded_movies | full | — | ~3.5k docs; `plot_embedding` (~12 KB/doc) excluído por projection; batch menor |

Na 1ª execução de uma coleção incremental não existe watermark: ela roda como carga inicial
(`load_type = full`) e já grava a watermark_final. As seguintes rodam como `incremental`.
