# Ingestão Moderna de Dados — sample_mflix → Bronze

> Trabalho individual: **Disraelle Gomes Batista** (matrícula 2652534) — Turma **<XX>**

Pipeline genérica e parametrizada que extrai as 6 coleções do `sample_mflix` (MongoDB) para a camada Bronze (Delta Lake), com rastreabilidade, controle de execuções e reconciliação.

## 1. Arquitetura
Ver [docs/ARQUITETURA.md](docs/ARQUITETURA.md).

```mermaid
flowchart LR
    M[(MongoDB sample_mflix)] -->|"extractor: lotes por _id, retry"| L["Landing (.jsonl por coleção/execução)"]
    L -->|"MERGE (_source_id,_row_hash)"| B[("Bronze Delta\n_ingestion_date")]
    L -.->|"sem _id / JSON inválido"| Q[("quarantine")]
    B --> C[("control_ingestion_log\n+ watermark")]
    C -->|"watermark_final"| M
```

## 2. Estrutura do repositório

```
config/      pipeline_config.yaml, collections.json
src/         config.py, extractor.py, loader.py, control.py, quality.py
jobs/        ingestion_job.py (Mongo → Landing), bronze_job.py (Landing → Bronze)
notebooks/   00_create_secrets, exploração, execuções de evidência
docs/        ARQUITETURA.md, SAMPLE_MFLIX.md, evidencias/
CONTRIBUICOES.md
```

## 3. Como executar
**Local (sem Databricks)** — Delta em disco via `deltalake`:
```powershell
pip install -r requirements.txt
$env:MONGO_URI = "<uri>"          # nunca versionar
python jobs/run_local.py          # todas as coleções (rode 3x para as evidências)
python jobs/run_local.py --log    # imprime control_ingestion_log
python jobs/bronze_job.py         # reprocessa a landing -> Bronze (idempotente)
python -m pytest tests -q
```
**Databricks:** criar o secret com `notebooks/00_create_secrets.py`, clonar o repo em Repos e rodar `jobs/ingestion_job.py` (landing em Volume, Bronze/log em Delta no Unity Catalog; Spark em `src/loader.py` e `src/control.py`). `src/local_backend.py` implementa as mesmas interfaces para execução local.

## 4. Decisões técnicas por requisito

### R1 — Pipeline genérica e parametrizada
- Parâmetros: `database`, `collection`, `modo_carga`, `campo_watermark`, `destino` (`config/collections.json`).
- Separação extract / load / control: `src/extractor.py`, `src/loader.py`, `src/control.py`.
- **Componente único:** o mesmo código processa as 6 coleções. `jobs/ingestion_job.py` itera sobre `config/collections.json` e chama `run_collection(params)` para cada uma; não há bloco copiado por coleção.
- **Parâmetros por coleção** (`CollectionParams` em `src/config.py`):

  | Parâmetro | Exemplo | Observação |
  |---|---|---|
  | `database` | `sample_mflix` | vem do topo do JSON |
  | `collection` | `comments` | |
  | `modo_carga` | `full` \| `incremental` | validado na criação |
  | `campo_watermark` | `date` | obrigatório se incremental |
  | `tipo_watermark` | `datetime` \| `string` | `movies.lastupdated` é texto na origem |
  | `destino` | `bronze.comments` | |
  | `projection`, `batch_size` | opcionais | `embedded_movies` usa lote de 500 (embeddings) |

- **Configuração externalizada:** `config/pipeline_config.yaml` (recursos, destino, limiares de qualidade, schema) e `config/collections.json` (parâmetros por coleção). Nenhum valor desses está no corpo do código. A URI do Atlas vem do secret `conn-db / cnn-mongodb-sampleflix`, criado em `notebooks/00_create_secrets.py`.
- **Separação de responsabilidades:**
  - *extract* → `src/extractor.py` (`MongoExtractor`)
  - *load* → `src/loader.py`
  - *control* → `src/control.py` e `src/quality.py`
  - *orquestração* → `jobs/`
- **Justificativa:** acrescentar uma coleção ou mudar o modo de carga exige só editar o JSON, sem tocar no código. A validação em `CollectionParams.__post_init__` falha cedo com mensagem clara (ex.: incremental sem `campo_watermark`).

### R2 — Boas práticas de recursos (mín. 4 técnicas)
| Técnica | Usada? | Onde | Justificativa |
|---|---|---|---|
| Leitura em lotes / paginação por `_id` | Sim | `MongoExtractor.read_batches` | Cada página é uma query `sort _id` + `$gt` do último `_id` + `limit(batch_size)`. Memória limitada a um lote; `embedded_movies` usa lote de 500 por causa dos embeddings. A paginação por chave (e não um cursor longo) torna cada página retentável sem perder a posição. |
| Projection / pushdown | Parcial | `params.projection`, `max_watermark` | O mecanismo existe e é configurável por coleção (`collections.json`), mas está `null` nas 6: a Bronze deve preservar o documento como veio (R6), então não projetamos na extração. É usado onde vale: `max_watermark` traz só o campo de watermark. |
| Paralelismo / nº de partições (small files, skew) | Parcial | Landing e Bronze | A landing gera 1 arquivo por coleção por execução (evita small files). A Bronze é particionada por `_ingestion_date` (poucas partições, sem skew por chave); `output_partitions: 1` está no YAML, mas o `BronzeWriter` Spark não faz `coalesce` explícito e o backend local grava um commit por lote de 5.000 linhas. |
| Sem collect()/toPandas()/list(cursor) | Sim, com exceção | `read_batches` | Nenhum `collect()`/`toPandas()`. Há `list(cursor)` apenas sobre a página já limitada por `.limit(batch_size)`, nunca sobre a coleção. A landing é escrita lote a lote em arquivo. |
| Connection pooling | Sim | `MongoExtractor.__init__` | Um único `MongoClient` (`maxPoolSize=10`) por execução, reaproveitado por todas as coleções e queries. |
| Retry com backoff | Sim | `MongoExtractor._with_retry` | Backoff exponencial (2, 4, 8, 16, 32 s) em `AutoReconnect`, `NetworkTimeout` e `ServerSelectionTimeoutError`; parâmetros em `pipeline_config.yaml` (`max_retries`, `backoff_seconds`). Testado com falha simulada: recuperou na 3ª tentativa e propagou o erro após esgotar. |

**Resumo:** 4 técnicas implementadas e verificadas (lotes, ausência de coleta total, pooling, retry com backoff). Projection está disponível e usada apenas em consultas auxiliares; paralelismo/partições será fechado na Bronze.

### R3 — Modos de carga e idempotência
| Coleção | Modo | Watermark | Justificativa |
|---|---|---|---|
| movies | incremental | `lastupdated` (texto `YYYY-MM-DD HH:MM:SS[.fffffffff]`, comparado como string) | Coleção grande (23.539) e sem outra coluna de data confiável; `lastupdated` reflete a última alteração do filme. |
| comments | incremental | `date` (BSON Date) | Maior volume (50.320) e crescimento natural por data. É a coleção usada nas evidências 2 e 3. |
| users | full | — | 185 docs, pequena e estável; recarregar é mais barato e simples que manter watermark. |
| theaters | full | — | 1.564 docs, dimensão estável, sem campo de data. |
| sessions | full | — | 1 doc, sem campo de data; o pipeline trata coleção minúscula sem exceção. |
| embedded_movies | full | — | 1.500 docs, sem campo de atualização confiável; lote reduzido (500) por causa dos embeddings. |

- **Watermark persistida em:** `control_ingestion_log.watermark_final` (`DeltaControl.get_last_watermark`). Só avança em execução `SUCCESS` e é mantida quando a execução não lê nada, então uma falha nunca "pula" dados.
- **Filtro incremental:** `{campo_watermark: {$gt: watermark}}`; sem watermark prévia, carga inicial completa.
- **Estratégia de idempotência (decisão):** a Bronze continua *append-only*, mas a gravação é um `MERGE ... WHEN NOT MATCHED THEN INSERT` pela chave `(_source_id, _row_hash)`, onde `_row_hash` é o hash do documento bruto. Efeito: rodar duas vezes não duplica nada; um documento reprocessado idêntico é ignorado; um documento alterado entra como nova versão (histórico preservado para a Silver pegar o *latest*). Isso também absorve a releitura de fronteira da watermark de string em `movies` (os 95 registros sem fração) e as recargas full.
- **Status da implementação:** watermark, filtro incremental e `MERGE` implementados e executados contra o MongoDB real. **Prova de idempotência:** na execução 2, as coleções full foram relidas (185, 1.564, 1, 1.500 registros) e 100% foram ignoradas (`qtd_gravada_destino = 0`); contagens e `_source_id` distintos na Bronze em `docs/evidencias/contagens_bronze.txt`. Teste automatizado em `tests/`.

### R4 — Rastreabilidade
Colunas: `_ingestion_id`, `_ingestion_timestamp`, `_source_path`, `_load_type`, `_ingestion_date` (+ `_source_id`). Geradas em `BronzeWriter._build` (Spark) e `LocalBronzeWriter.load` (local).

### R5 — Tabela de controle
`<catalog>.bronze.control_ingestion_log` — colunas conforme enunciado. DDL em `src/control.py` (`LOG_DDL_COLUMNS`); inclui extras `qtd_ignorada_duplicada` e `qtd_quarentena`.

### R6 — Camada Bronze
- Formato: Delta Lake.
- Particionamento: `_ingestion_date`; landing `<collection>/<collection>_<ts>_<id>.jsonl`.
- Nomenclatura: `<catalog>.bronze.<collection>`; controle `bronze.control_ingestion_log`; quarentena `bronze.quarantine`.
- Append-only: só INSERT (MERGE WHEN NOT MATCHED); documento guardado bruto em `_raw_json`, sem regra de negócio.

### R7 — Schema drift e registros inválidos
- Estratégia: **JSON bruto** (`_raw_json`) + colunas de controle; campo novo/ausente/tipo divergente não quebra a carga.
- Impacto na Silver: faz o parse com schema explícito e trata divergências de tipo.
- Quarentena: registros sem `_id` ou JSON inválido vão para `bronze.quarantine`, nunca descartados.

### R8 — Reconciliação e qualidade
| Checagem | Limiar | Resultado se violar |
|---|---|---|
| Origem × destino | >0% PARTIAL; >1% FAILED | PARTIAL / FAILED |
| % nulos em `_source_id` | >0% | PARTIAL |
| Duplicidade de `_source_id` no lote | >0% | PARTIAL |

## 5. Evidências de execução
Ver `docs/evidencias/` e a saída da `control_ingestion_log`:

1. Carga full inicial — `docs/evidencias/control_ingestion_log.txt` (execução 1: 23.539 movies, 50.320 comments, 185 users, 1.564 theaters, 1 session, 1.500 embedded_movies)
2. Incremental sem novidades — mesmo arquivo (execução 2: lidas=0 nas incrementais; full reprocessadas ignoradas = idempotência)
3. Incremental com dados novos — mesmo arquivo (execução 3: 2 comentários de teste `[evidencia-execucao-3]` inseridos na origem, lidas=2; removidos da origem depois da execução; contagens em `contagens_bronze.txt`, sem duplicados)

## 6. Bônus implementados
- Testes automatizados: `tests/` (qualidade, watermark, hash, idempotência, quarentena).

## 7. Limitações conhecidas
- Evidências geradas com o backend local (`deltalake`), não no Databricks; `jobs/bronze_job.py` é um job de reprocessamento (landing→Bronze); no fluxo normal a carga da Bronze roda dentro do `IngestionPipeline`.
- Watermark de `movies` é string; documentos com `lastupdated` ausente nunca entram na carga incremental.

## 8. Contribuições
Ver [CONTRIBUICOES.md](CONTRIBUICOES.md).

## 9. Checklist de entrega

Estado verificado em 2026-12-12 (`[x]` feito e verificado; `[ ]` pendente).

- [x] A pipeline processa todas as coleções com o mesmo código (`IngestionPipeline` + `config/collections.json`)
- [x] Pelo menos uma coleção incremental com watermark persistida (`movies` e `comments`, em `control_ingestion_log.watermark_final`)
- [x] `control_ingestion_log` com **3 execuções** (18 linhas, 6 coleções × 3; `docs/evidencias/control_ingestion_log.txt`)
- [x] Colunas de rastreabilidade R4 em todas as tabelas Bronze (`_ingestion_id`, `_ingestion_timestamp`, `_source_path`, `_load_type`, `_ingestion_date`)
- [x] Evidências salvas em texto: `docs/evidencias/control_ingestion_log.txt`, `contagens_bronze.txt`
- [x] Evidências em PNG em `docs/evidencias/` (`execucao_01_full_load.png`, `execucao_02_incremental_sem_novidades.png`, `execucao_03_incremental_com_dados.png`), geradas a partir do `control_ingestion_log` por `jobs/gerar_evidencias_png.py` (renderização da tabela, não captura de tela)
- [x] README com diagrama de arquitetura; `docs/ARQUITETURA.md` com o fluxo real
- [x] Nenhuma credencial na árvore de trabalho (`git grep` por URI/senha vazio). Ressalva: o commit `init` do repositório original (template) contém uma URI de exemplo em `code-samples/create-secret.py`; esta entrega a remove, mas o commit antigo faz parte do histórico do repositório original e não pode ser apagado por um PR
- [x] Branch da entrega publicada no fork a partir do histórico do repositório original (para o PR ter ancestral comum)
- [x] `CONTRIBUICOES.md` preenchido, com commits
- [x] Testes automatizados passando (`python -m pytest tests -q`)
- [ ] Execução equivalente no Databricks (as evidências vieram do backend local `jobs/run_local.py`)
- [ ] Pull Request aberto: título `[Trabalho Final] <Grupo> — Turma <XX>`, corpo com a saída do `control_ingestion_log` das 3 execuções

