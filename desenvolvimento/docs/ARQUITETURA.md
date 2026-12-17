# Arquitetura da solução

## Fluxo

```mermaid
flowchart TB
    subgraph SOURCE[Origem]
        M[(MongoDB do professor<br/>sample_mflix)]
        C1[movies]
        C2[comments]
        C3[users]
        C4[theaters]
        C5[sessions]
        C6[embedded_movies]
        M --- C1 & C2 & C3 & C4 & C5 & C6
    end

    subgraph CONFIG[Configuração e segurança]
        CFG[pipeline_config.yaml<br/>collections.json]
        SEC[Databricks Secret Scope]
    end

    subgraph ENGINE[Engine genérica]
        EXT[Extract<br/>batch + retry + watermark]
        VAL[Validate<br/>chave + duplicidade + contagem]
        LAND[Landing<br/>JSONL por lote e dia]
        LOAD[Bronze<br/>Delta idempotente]
        CTL[Control<br/>status + watermark]
        EXT --> VAL --> LAND --> LOAD --> CTL
    end

    subgraph LAKE[Lakehouse]
        BR[(Bronze Delta<br/>documento bruto)]
        VOL[(Volume Landing<br/>JSONL bruto por período)]
        LOG[(control_ingestion_log)]
        Q[(quarentena)]
    end

    M --> EXT
    CFG --> EXT
    SEC -. URI .-> EXT
    LAND --> VOL
    LOAD --> BR
    VAL -. inválidos .-> Q
    CTL --> LOG
```

## Formato do registro Bronze

| Coluna | Finalidade |
|---|---|
| `_source_id` | `_id` original normalizado como string |
| `_raw_document` | documento completo em MongoDB Extended JSON |
| `_ingestion_id` | UUID da execução |
| `_ingestion_timestamp` | instante UTC da gravação |
| `_source_path` | sistema de origem (`mongodb_atlas`) |
| `_load_type` | `full` ou `incremental` |
| `_ingestion_date` | data UTC usada no particionamento |

Os campos com prefixo `_` são técnicos. O documento de negócio não é renomeado,
achatado ou filtrado na Bronze.

## Controle de execuções

`<catalog>.bronze.control_ingestion_log` registra uma linha por execução e
coleção, com `_ingestion_id`, `collection`, `load_type`, watermarks inicial e
final, contagens lidas, gravadas, já existentes e em quarentena, horários,
duração, status e mensagem de erro. Apenas uma execução `SUCCESS` fornece a
watermark para a próxima carga incremental.

Documentos que não puderem ser serializados são gravados em
`<catalog>.quarantine.invalid_documents`, com identificador de execução, coleção,
identificador de origem, conteúdo recuperado e motivo.

## Decisões e justificativas

### Documento bruto em Extended JSON

O MongoDB aceita campos ausentes, novos e com tipos divergentes. Persistir o BSON
serializado elimina a dependência de inferência de schema na ingestão e preserva
ObjectId, datas e demais tipos BSON. A Silver será responsável por interpretar e
tipar os campos necessários.

### Idempotência append-only

Antes da escrita, o loader compara as chaves do lote com `_source_id` já
materializadas na tabela da coleção. Apenas chaves novas são anexadas. Não há
`UPDATE` nem `DELETE` na Bronze. Duplicidades dentro do lote são reportadas antes
da gravação.

### Watermark

A watermark é lida somente de execuções `SUCCESS` no log de controle. O filtro
incremental usa valor maior que a última watermark. O valor final só é confirmado
depois da reconciliação; uma falha não avança o estado.

### Uso de recursos

1. Cursor MongoDB com `batch_size`, sem materializar a coleção inteira no driver.
2. `MongoClient` único por execução, aproveitando connection pooling e retry de
   leitura.
3. Nenhum `collect()`, `toPandas()` ou `list(cursor)` para coleções grandes.
4. Número de partições configurável por coleção para controlar small files.
5. Retry com backoff para falhas transitórias.
6. Projeção configurável, embora a configuração Bronze padrão preserve todos os
   campos de negócio.

## Nomenclatura

- Arquivos Landing: `/Volumes/<catalog>/landing/files/<database>/<collection>/AAAA/AAAA-MM/AAAA-MM-DD/*.jsonl`.
- Cada arquivo contém um lote de documentos MongoDB em Extended JSON canônico, um documento por linha.
- Tabelas: `<catalog>.bronze.<collection>`.
- Controle: `<catalog>.bronze.control_ingestion_log`.
- Quarentena: `<catalog>.quarantine.invalid_documents`.
- Partição física: `_ingestion_date`.
