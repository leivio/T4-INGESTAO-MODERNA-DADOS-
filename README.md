# Ingestão Moderna de Dados — sample_mflix → Bronze (Databricks)

Pipeline genérica e parametrizada que extrai **as 6 coleções** do banco `sample_mflix`
(MongoDB) para uma **landing zone** e as consolida na **camada Bronze em Delta Lake**,
com watermark persistida, idempotência, rastreabilidade completa, tabela de controle
de execuções e reconciliação de qualidade.

> Diagrama e decisões detalhadas: [docs/ARQUITETURA.md](docs/ARQUITETURA.md) ·
> Contribuições: [CONTRIBUICOES.md](CONTRIBUICOES.md) · Evidências: [docs/evidencias/](docs/evidencias/) ·
> Apresentação: [docs/apresentacao_ingestao_sample_mflix_bronze.pptx](docs/apresentacao_ingestao_sample_mflix_bronze.pptx)

---

## 1. Arquitetura

```
MongoDB ──(jobs/ingestion_job)──► Landing Volume (JSONL + manifestos)
                                      │
                         (jobs/bronze_job: Auto Loader availableNow)
                                      ▼
                       Bronze Delta  bronze.mflix_<collection>   (append-only, partição _ingestion_date)
                       Controle      bronze.control_ingestion_log (1 linha por coleção × execução)
```

As duas etapas são desacopladas por **manifestos**: a extração publica os arquivos e um
manifesto por coleção; a etapa Bronze consome os arquivos novos, calcula a reconciliação
de cada manifesto pendente e grava o log. Podem rodar juntas (`notebooks/03`) ou como
tasks de um Workflow (`jobs/workflow_mflix_ingestao.json`).

## 2. Estrutura do repositório

```
config/      pipeline_config.yaml (geral) · collections.json (parâmetros por coleção) — sem credenciais
src/mflix_ingestion/
  config.py     R1  configuração externalizada + validação
  extractor.py  R2  EXTRACT: pool, batchSize, projection, sort determinístico, retry+retomada
  landing.py        JSONL em lotes, staging → publish atômico, manifestos
  watermark.py  R3  watermark composta (campo, _id) e filtros
  bronze.py     R3/R4/R6/R7  LOAD: Auto Loader + colunas de controle + MERGE insert-only
  control.py    R5  CONTROL: control_ingestion_log e leitura da watermark
  quality.py    R8  reconciliação e regras de status
  pipeline.py       orquestração extract → bronze
  runtime.py        widgets ↔ parâmetros
jobs/        ingestion_job.py · bronze_job.py · workflow_mflix_ingestao.json
notebooks/   00_criar_secrets · 01_setup_ambiente · 02_exploracao_origem · 03_executar_pipeline
             04_inserir_dados_teste · 05_evidencias_observabilidade · 06_reset_ambiente
tests/       pytest (sem Spark): watermark, qualidade, config, landing, retry/retomada
docs/        ARQUITETURA.md · SAMPLE_MFLIX.md · evidencias/
```

## 3. Como executar

**Pré-requisitos:** workspace Databricks com Unity Catalog (Free Edition/Serverless serve),
repositório clonado como **Git folder**, acesso de leitura ao MongoDB (e de escrita para a Execução 3).

1. **Secrets (uma vez):** rode `notebooks/00_criar_secrets` informando a URI no widget, ou use a CLI:
   `databricks secrets create-scope conn-db` + `databricks secrets put-secret conn-db cnn-mongodb-sampleflix`.
2. **Config:** ajuste `destino.catalog` em `config/pipeline_config.yaml` para o catálogo do workspace.
3. **Setup:** rode `notebooks/01_setup_ambiente` (schemas, volumes, tabela de controle).
4. **(Opcional) Exploração:** `notebooks/02_exploracao_origem` (volumes, ranges de watermark, drift de tipos).
5. **Execuções de evidência** (`notebooks/03_executar_pipeline`):
   | # | Ação | Esperado na `control_ingestion_log` |
   |---|---|---|
   | 1 | `collection=all` | 6 linhas; `load_type=full`; `qtd_lida_origem` = volumes da origem |
   | 2 | `collection=comments` | `load_type=incremental`, `qtd_lida_origem=0`, `SUCCESS` |
   | 3 | `notebooks/04_inserir_dados_teste` e depois `collection=comments` | `qtd_lida_origem` = docs inseridos; sem duplicar |
6. **Evidências:** `notebooks/05_evidencias_observabilidade` e salvar prints em `docs/evidencias/`.
7. **Workflow (opcional):** substitua `<REPO_PATH>`/e-mail em `jobs/workflow_mflix_ingestao.json` e
   `databricks jobs create --json @jobs/workflow_mflix_ingestao.json`.

Parâmetros (widgets) aceitos pelos jobs: `collection` (`all` | nome | `a,b`), `database`,
`modo_carga` (`full`|`incremental`), `campo_watermark`, `tipo_watermark`, `destino`, `config_dir`.
Vazio = valor do arquivo de configuração. Ex.: `collection=movies, modo_carga=full` força uma
ressincronização completa de movies sem duplicar nada (MERGE por hash).

**Testes locais:** `pip install -r requirements-dev.txt && pytest -q`

## 4. Decisões técnicas e justificativas

### R1 — Pipeline genérica
Um único `IngestionPipeline` processa qualquer coleção a partir de um `CollectionConfig`
(`database`, `collection`, `modo_carga`, `campo_watermark`, `tipo_watermark`, `destino`,
`batch_size`, `projection`). Nenhum parâmetro de negócio no código; a configuração é validada
ao carregar (ex.: incremental sem watermark, projection que exclui a watermark, destino fora do
padrão `catalog.schema.tabela`, credencial no arquivo → erro). Separação: `extractor` (extract) /
`landing`+`bronze` (load) / `control`+`quality` (control).

### R2 — Uso de recursos (6 técnicas)
| Técnica | Onde | Justificativa |
|---|---|---|
| Leitura em lotes | `find(batch_size=…)` por coleção | o cursor traz N docs por round-trip; memória do driver constante. `embedded_movies` usa lote menor (docs largos) |
| Projection / pushdown | `collections.json → projection` | remove `password`, `jwt` (segurança) e `plot_embedding` (~12 KB/doc ≈ 42 MB sem valor na Bronze) **no servidor** |
| Sem `collect`/`toPandas`/`list(cursor)` | todo o código | documentos fluem cursor → arquivo linha a linha. Exceções justificadas: `.first()`/`limit(1)` de 1 linha (watermark, agregados de qualidade) |
| Pool / reuso de conexão | `MongoExtractor` | 1 `MongoClient` (maxPoolSize=10) por execução, reutilizado nas 6 coleções |
| Retry com backoff | `utils.retry`, `iter_documents` | erros transitórios (`AutoReconnect`, `NetworkTimeout`…) → backoff exponencial com jitter; a leitura **retoma da última chave** (sem reler/duplicar). Erros de lógica não são repetidos |
| Arquivos/partições no destino | landing 25k docs/arquivo; Bronze `optimizeWrite` + `autoCompact`, partição só por `_ingestion_date` | evita small files (o exemplo inicial gerava 1 arquivo/doc) e skew; poucas partições de baixa cardinalidade |

### R3 — Modos de carga e idempotência
- **Full:** `users`, `theaters`, `sessions`, `embedded_movies` (leitura ordenada por `_id`).
- **Incremental:** `comments` (`date`, ISODate) e `movies` (`lastupdated`, string em formato fixo).
- **Watermark composta `(campo, _id)`:** filtro `campo > v OR (campo = v AND _id > id)` com ordenação
  `(campo, _id)`. Evita os dois problemas da watermark simples: `>` perde documentos com o mesmo
  timestamp que chegam depois; `>=` relê a última linha sempre. Persistida na
  `control_ingestion_log` (`watermark_final`, `watermark_final_id`) e só avança em `SUCCESS`/`PARTIAL`.
- **Idempotência em 3 camadas:** watermark (não relê a origem) → checkpoint do Auto Loader (arquivo
  processado uma vez) → **MERGE insert-only por `(_source_id, _record_hash)`** (o mesmo dado nunca é
  inserido 2x). A Bronze continua append-only: não há UPDATE/DELETE; uma versão nova de um
  documento (hash diferente) entra como nova linha (histórico; o *latest record* é resolvido na Silver).
- **Escrita atômica:** arquivos vão para `_staging` e só são publicados ao final da extração; em falha,
  o staging é descartado e nada parcial chega à Bronze.

### R4 — Rastreabilidade
Todas as tabelas Bronze têm: `_ingestion_id` (UUID da execução), `_ingestion_timestamp` (UTC),
`_source_path` (`mongodb_atlas`), `_load_type`, `_ingestion_date` (partição), e ainda
`_source_id` (`_id` como string), `_source_database`, `_source_collection`, `_source_file` (arquivo
da landing que originou a linha) e `_record_hash` (SHA-256 do documento). `_ingestion_id`,
`_load_type` e `_ingestion_date` vêm do **caminho do arquivo** gravado pela extração, então ficam
corretos mesmo se a Bronze for processada depois.

### R5 — `control_ingestion_log`
Uma linha por coleção × execução, com todas as colunas exigidas (`_ingestion_id`, `collection`,
`load_type`, `watermark_inicial/final`, `qtd_lida_origem`, `qtd_gravada_destino`, `start_time`,
`end_time`, `duracao_seg`, `status`, `mensagem_erro`) e mais as métricas de reconciliação
(`qtd_ignorada_idempotencia`, `qtd_ausente_destino`, `qtd_duplicada_lote`, `pct_nulos_source_id`,
`qtd_total_origem/destino`, `divergencia_*_pct`, `landing_path`). Falhas de extração também
são registradas (`FAILED` + mensagem). Ela também é a fonte da watermark.

### R6 — Bronze fiel à origem
Delta, append-only (só INSERT), nomes e aninhamento originais (structs/arrays), sem regra de
negócio. As únicas exclusões são as projections de `password`, `jwt` e `plot_embedding`, por
**segurança e custo**, e não por conveniência: estão documentadas e são configuráveis.
Nomenclatura em [docs/ARQUITETURA.md](docs/ARQUITETURA.md#camadas-e-nomenclatura).

### R7 — Schema drift
**Escolha:** schema inferido pelo Auto Loader na 1ª carga e **persistido** (`schemaLocation`),
`inferColumnTypes=true`, `schemaEvolutionMode=rescue`.
- *campo novo* → não altera a tabela; vai para `_rescued_data` (JSON);
- *campo ausente* → `NULL`;
- *tipo divergente* (ex.: `imdb.rating` numérico em uns docs e `""` em outros) → quando o tipo
  inferido não comporta o valor, o original vai para `_rescued_data`. Na inferência, tipos
  conflitantes são promovidos a `string`, então nada se perde;
- o pipeline **nunca falha** por drift e **nenhum registro é descartado**.

**Alternativa considerada:** guardar o documento inteiro como string JSON/VARIANT + colunas de controle.
É imune a drift, mas toda consulta e a Silver precisam fazer parsing, e erros de tipo só aparecem
depois. **Impacto na Silver:** ela lê colunas tipadas, faz `from_json` de `_rescued_data` para
promover campos novos de forma explícita/versionada e escolhe o *latest record* por `_source_id`.
Para incorporar um campo novo como coluna: apagar o `schemaLocation` da coleção (ou usar
`schemaEvolutionMode=addNewColumns`); o MERGE aceita colunas novas (`autoMerge`).

### R8 — Reconciliação e qualidade (limiares em `pipeline_config.yaml → qualidade`)
| Verificação | Regra | Status |
|---|---|---|
| `_source_id` nulo | > 0 | **FAILED** |
| Divergência do lote = (ids do lote ausentes na Bronze + \|lidos − landing\|) / lidos | > 1% | **FAILED** |
| idem | > 0% e ≤ 1% | **PARTIAL** |
| `_source_id` duplicado no lote | > 0 | **PARTIAL** |
| Divergência acumulada = \|count origem − count distinct `_source_id` Bronze\| / origem | > 0.5% | **PARTIAL** (deleções na origem não são propagadas para a Bronze, que é append-only) |

A reconciliação do lote compara **ids**, e não apenas contagens: um registro ignorado por
idempotência não conta como divergência, mas um registro perdido conta. Se algum lote fica
`FAILED`, o job termina com erro (`falhar_job_em_failed`), o que dispara o retry/notificação do Workflow.

## 5. Bônus implementados
- **(+5) Ingestão orientada a arquivos:** landing + Auto Loader com checkpoint e schema persistido.
- **(+4) Orquestração:** `jobs/workflow_mflix_ingestao.json` (2 tasks com dependência, cron, retry, e-mail em falha).
- **(+3) Testes automatizados:** `tests/` (47 testes: filtros de watermark/empates, retomada após falha
  de rede, regras de qualidade, serialização BSON, rotação/abort da landing, schema do log).
- **(+3) Observabilidade:** consultas de volume/dia, duração e taxa de falha em `notebooks/05` (base para um AI/BI Dashboard).

## 6. Limitações conhecidas
- **Deleções na origem** não são capturadas por watermark (só CDC/Change Streams). Aparecem como divergência acumulada (PARTIAL).
- **Updates sem alterar o campo watermark** não são capturados no incremental. Mitigação: rodar periodicamente com `modo_carga=full` (sem duplicar, graças ao hash).
- **Documentos sem o campo watermark** inseridos após a carga inicial (ex.: `movies` sem `lastupdated`) só entram num full.
- Sem índice em `comments.date`/`movies.lastupdated`, a ordenação é feita em memória no MongoDB (`allowDiskUse=true`). Em produção, criar índices `{date: 1, _id: 1}`.
- Se a extração rodar de novo antes da etapa Bronze registrar a anterior, a watermark não terá avançado e os mesmos dados serão reextraídos. Não há duplicação (MERGE por hash), apenas retrabalho.
- Hash calculado sobre o schema tipado: se o `schemaLocation` for recriado, o mesmo documento pode gerar hash diferente e entrar como nova versão.
- Nomes de campo com caracteres inválidos para Delta (`espaço , ; { } ( ) = \n \t`) exigiriam `delta.columnMapping.mode=name`. Não ocorrem no sample_mflix.
- `count_documents` total e extração não são uma transação: inserções concorrentes durante a carga podem gerar pequena divergência acumulada.
