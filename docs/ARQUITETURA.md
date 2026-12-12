# Arquitetura — Ingestão sample_mflix

---

## Fluxo implementado

```mermaid
flowchart LR
    subgraph ORIGEM
        M[(MongoDB<br/>sample_mflix)]
    end

    subgraph DATABRICKS["Databricks — Unity Catalog (meucatalogo)"]
        direction TB
        CFG[/"config/collections.json"/]
        SEC[["Secrets: conn-db"]]
        subgraph JOB["jobs/ingestion_job (um RUN_ID por execução)"]
            direction LR
            E["Extract<br/>projeção + watermark<br/>lotes de 5.000"]
            L["Load<br/>colunas R4<br/>full: limpa o dia<br/>incremental: MERGE"]
            K["Control<br/>validações R8<br/>status"]
            E --> L --> K
        end
        B[("bronze.&lt;coleção&gt;<br/>Delta · _ingestion_date")]
        C[("bronze.control_ingestion_log")]
        CFG --> JOB
        SEC --> JOB
        L --> B
        K --> C
        C -. "watermark_final da última execução SUCCESS" .-> E
    end

    M -->|pymongo| E
```

---

## Camadas

### Landing
- **Não utilizada nesta solução.** A extração grava diretamente na Bronze.
- A Bronze já cumpre o papel de registro fiel da origem: o documento é preservado inteiro em JSON, com rastreabilidade por registro.
  Uma landing de arquivos + Auto Loader acrescentaria uma etapa e um ponto de falha sem ganho de fidelidade para este caso;
  fica como evolução possível (bônus de ingestão orientada a arquivos).

### Bronze
- Tabelas Delta no Unity Catalog: `meucatalogo.bronze.<collection>` (`movies`, `comments`, `users`, `theaters`, `sessions`, `embedded_movies`).
- Mesmo schema em todas: `_source_id`, `body` (documento JSON) e as colunas `_ingestion_id`, `_ingestion_timestamp`, `_source_path`, `_load_type`, `_ingestion_date`.
- Particionadas por `_ingestion_date`. Sem transformação de negócio.

### Control
- Tabela `meucatalogo.bronze.control_ingestion_log`, uma linha por coleção por execução (inclusive falhas).
- Fonte da watermark persistida e das validações de qualidade.

### Nomenclatura
- Catálogo: `meucatalogo` · Schema: `bronze` · Tabela: nome da coleção no MongoDB, sem prefixo.
- Tabela de controle no mesmo schema, com nome descritivo (`control_ingestion_log`).

---

## Decisões técnicas

**Formato dos arquivos na landing:**
```
Decisão: não há landing; a extração grava direto em Delta na Bronze.
Justificativa: o documento é preservado inteiro (JSON em texto) na própria Bronze, que é append por lote e rastreável
por _ingestion_id; menos etapas e menos pontos de falha.
```

**Trigger do job Bronze:**
```
Decisão: scheduled (ou execução manual).
Justificativa: a origem é um banco consultado sob demanda, não um fluxo de arquivos; a carga incremental por watermark
torna execuções frequentes baratas (a execução sem novidades leu 0 documentos de comments).
```

**Estratégia de idempotência na Bronze:**
```
Decisão: full → remove a carga do dia da coleção e regrava (partição do dia sobrescrita);
         incremental → MERGE inserindo apenas _source_id inexistentes.
Justificativa: rodar duas vezes no mesmo dia não duplica (comprovado nas execuções 2 e 3); cargas de dias anteriores
são mantidas; o MERGE protege inclusive a repetição de uma execução que falhou no meio.
```

**Tratamento de schema drift:**
```
Decisão: persistir o documento inteiro como JSON em texto (coluna body) + colunas de controle.
Justificativa: campos e tipos variam entre documentos (ex.: movies.year com int e string; imdb.rating com double, int e "");
nada é descartado nem quebra a gravação. A tipagem explícita fica para a Silver (from_json + schema).
```

**Modos de carga por coleção:**

| Coleção | Modo | Watermark field | Justificativa |
|---|---|---|---|
| movies | full | — | `lastupdated` é string; volume comporta full |
| comments | incremental | `date` | maior coleção; ISODate nativo |
| users | full | — | pequena; `password` excluído na projeção |
| theaters | full | — | pequena e estável |
| sessions | full | — | quase vazia; `jwt` excluído na projeção |
| embedded_movies | full | — | `plot_embedding` excluído na projeção (memória) |
