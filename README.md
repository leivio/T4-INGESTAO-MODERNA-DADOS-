# Trabalho Final — Ingestão Moderna de Dados (T4)

Pipeline genérica que ingere as 6 coleções do MongoDB `sample_mflix` para a camada **Bronze** do
Databricks (Unity Catalog + Delta Lake), com carga full e incremental, watermark persistida,
idempotência, rastreabilidade, tabela de controle e reconciliação.

**Autor:** Weyne Gabriel — trabalho individual (ver [CONTRIBUICOES.md](CONTRIBUICOES.md))

---

## Arquitetura

```mermaid
flowchart LR
    M[("MongoDB<br/>sample_mflix")] -->|"pymongo · projection<br/>$gt watermark"| T1
    D[["dump Extended JSON<br/>(modo arquivo)"]] -.-> T1
    T1["ingestion_job"] -->|"*.jsonl"| L["landing.mflix<br/>(volume)"]
    T1 -->|EXTRACTED| C[("control_ingestion_log")]
    L --> T2["bronze_job<br/>Auto Loader<br/>availableNow"]
    T2 -->|"MERGE só-insert"| B[("bronze.&lt;colecao&gt;<br/>Delta")]
    T2 -->|"SUCCESS / PARTIAL / FAILED"| C
    C -->|"última watermark"| T1
    B --> S[("silver.*<br/>(bônus)")]
```

Detalhes, decisões e diagrama completo: **[docs/ARQUITETURA.md](docs/ARQUITETURA.md)**.

O fluxo segue o modelo das aulas: **extração para a landing → Auto Loader com checkpoint → Delta**.
A extração usa a mesma abordagem do `MongoReader` (pymongo + secret `conn-db/cnn-mongodb-sampleflix`),
mas sem carregar a coleção inteira na memória.

---

## Estrutura

```
.
├── README.md
├── CONTRIBUICOES.md
├── requirements.txt
├── config/
│   ├── pipeline_config.yaml      # catálogo, origem, batch, retry, limiar (sem credenciais)
│   └── collections.json          # modo de carga, watermark e projection de cada coleção
├── src/mflix_ingestion/          # código da pipeline (orientado a objetos)
│   ├── config.py                 #   leitura/validação da configuração
│   ├── sources.py                #   EXTRACT: MongoSource (pymongo) e FileSource (dump)
│   ├── extractor.py              #   EXTRACT: origem -> arquivos JSONL na landing
│   ├── bronze.py                 #   LOAD: Auto Loader -> Delta (MERGE só-insert)
│   ├── control.py                #   CONTROL: control_ingestion_log e watermark
│   ├── quality.py                #   CONTROL: reconciliação, status e schema drift
│   └── utils.py                  #   watermark, retry com backoff, nomes de arquivo
├── jobs/
│   ├── ingestion_job.py          # task 1 do Job
│   └── bronze_job.py             # task 2 do Job
├── notebooks/
│   ├── 00_criar_secret.py        # cria o secret do MongoDB (rodar 1 vez, fora do fluxo)
│   ├── 01_setup_catalogo.py      # catálogo, schemas, volumes, tabelas de controle
│   ├── 02_preparar_simulacao.py  # confere o dump (modo arquivo)
│   ├── 03_inserir_comentarios.py # insere 1–3 comentários para a Execução 3
│   ├── 04_evidencias.py          # consultas das evidências + tabela para o PR
│   ├── 05_silver_movies.py       # bônus: camada Silver
│   └── 99_resetar_ambiente.py    # zera o que a pipeline gerou (desenvolvimento)
├── resources/job_ingestao_mflix.json   # definição do Job (3 tasks)
├── tests/                        # 42 testes (pytest)
└── docs/
    ├── ARQUITETURA.md
    ├── SAMPLE_MFLIX.md           # (do repositório original)
    └── evidencias/
```

---

## Como os requisitos foram atendidos

### R1 — Pipeline genérica e parametrizada
- Um único código processa as 6 coleções; tudo que muda por coleção está em `config/collections.json`
  (`database`, `collection`, `modo_carga`, `campo_watermark`, `tipo_watermark`, `destino`, `projecao_excluir`)
  e o resto em `config/pipeline_config.yaml`. A configuração é validada ao carregar (`ConfigError`).
- Orientação a objetos com responsabilidades separadas: **extração** (`Source`, `MongoSource`,
  `FileSource`, `Extractor`), **carga** (`BronzeLoader`) e **controle** (`ControlLog`, `Reconciler`, `SchemaTracker`).
- Os jobs aceitam parâmetros (`colecoes`, `modo_origem`) para rodar uma coleção só sem editar código.

### R2 — Boas práticas de recursos (6 aplicadas)
| Prática | Onde |
|---|---|
| Leitura em lotes | `cursor.batch_size(5000)` (`extracao.batch_size`) |
| Projection na origem | `password`, `jwt` e `plot_embedding` excluídos **no MongoDB**, não depois |
| Sem `collect()`/`list(cursor)` | cada documento é escrito no arquivo assim que chega do cursor: memória constante |
| Controle de arquivos | até 10 mil docs por arquivo; `optimizeWrite`/`autoCompact` na Bronze; partição por data |
| Pool de conexões | um único `MongoClient` (`maxPoolSize=10`, `retryReads`) por execução |
| Retry com backoff exponencial | falhas de rede (`AutoReconnect`, `NetworkTimeout`...) repetem em 2s, 4s, 8s; a tentativa que falha apaga seus arquivos parciais |

### R3 — Full e incremental, idempotente
- `comments` (por `date`) e `movies` (por `lastupdated`) são incrementais; as demais são full (justificativas em `collections.json`).
- A watermark fica em `control_ingestion_log.watermark_final` e só conta quando a execução terminou `SUCCESS`/`PARTIAL`.
- Filtro estrito `$gt`: rodar de novo sem novidade lê 0 documentos.
- Reexecutar uma carga full não duplica: o MERGE só insere `(_source_id, _record_hash)` que ainda não existem.

### R4 — Rastreabilidade
Todas as tabelas Bronze têm `_ingestion_id`, `_ingestion_timestamp`, `_source_path`, `_load_type` e
`_ingestion_date` (partição), além de `_source_file`, `_source_id` e `_record_hash`.

### R5 — Tabela de controle
`bronze.control_ingestion_log` com todas as colunas pedidas (`_ingestion_id`, `collection`, `load_type`,
`watermark_inicial`, `watermark_final`, `qtd_lida_origem`, `qtd_gravada_destino`, `start_time`, `end_time`,
`duracao_seg`, `status`, `mensagem_erro`) e as métricas da reconciliação (`qtd_landing`,
`qtd_duplicados_ignorados`, `qtd_source_id_nulo`, `pct_source_id_nulo`, `qtd_duplicados_lote`,
`qtd_total_origem`, `qtd_acumulada_destino`, `divergencia_acumulada_pct`, `arquivos_landing`, `job_run_id`).

### R6 — Bronze fiel e append-only
Delta, sem transformação de negócio: o documento original vai inteiro em `payload`. O MERGE não tem
`UPDATE` nem `DELETE`, então a tabela só cresce.

### R7 — Schema drift e registros inválidos
- Campo novo, campo ausente ou tipo diferente não quebram nada: o JSON é guardado como veio.
- O schema de cada lote é inferido (`schema_of_json_agg`) e salvo em `control_schema_history` com os campos novos/ausentes.
- Linha que não é JSON válido ou não tem `_id` **não é descartada**: entra na Bronze com `_quarantine_reason`
  preenchido e deixa a execução `PARTIAL`.

### R8 — Reconciliação e qualidade
Por execução e acumulada, com limiar documentado (tabela completa em [docs/ARQUITETURA.md](docs/ARQUITETURA.md#reconciliação-e-status-r8)):
- origem × landing diferente → `FAILED`;
- `_source_id` nulo, `_source_id` duplicado no lote ou divergência acumulada acima de **1%** → `PARTIAL`;
- tudo dentro do limite → `SUCCESS`.

### Bônus implementados
| Bônus | Implementação |
|---|---|
| Auto Loader (+5) | `cloudFiles` com checkpoint por coleção, `availableNow`, extração para landing zone |
| Orquestração (parcial) | Job com 3 tasks e dependências (`resources/job_ingestao_mflix.json`), `run_if = ALL_DONE` na Bronze. Sem agendamento e sem notificação configurados |
| Silver (+4) | `notebooks/05_silver_movies.py`: schema explícito, structs achatadas, arrays explodidos, última versão por filme |
| Testes (+3) | 42 testes `pytest` (watermark, retry, projection, chunking, falha no meio, regra de status, transformação Spark) |

---

## Resultados das execuções obrigatórias

Saída do `control_ingestion_log` (gerada pelo `notebooks/04_evidencias`, seção 8). Prints em [docs/evidencias](docs/evidencias/).

| execucao | collection | load_type | status | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | qtd_acumulada_destino | qtd_total_origem | duracao_seg |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | comments | full | SUCCESS |  | 2018-08-14T15:05:03.142000 | 50304 | 50304 | 50304 | 50304 | 120.1 |
| 1 | embedded_movies | full | SUCCESS |  |  | 1500 | 1500 | 1500 | 1500 | 123.3 |
| 1 | movies | full | SUCCESS |  | 2015-09-17 17:31:50.663000000 | 23539 | 23539 | 23539 | 23539 | 130.8 |
| 1 | sessions | full | SUCCESS |  |  | 1 | 1 | 1 | 1 | 121.0 |
| 1 | theaters | full | SUCCESS |  |  | 1564 | 1564 | 1564 | 1564 | 119.0 |
| 1 | users | full | SUCCESS |  |  | 185 | 185 | 185 | 185 | 116.8 |
| 2 | comments | incremental | SUCCESS | 2018-08-14T15:05:03.142000 | 2018-08-14T15:05:03.142000 | 0 | 0 | 50304 | 50304 | 58.0 |
| 2 | movies | incremental | SUCCESS | 2015-09-17 17:31:50.663000000 | 2015-09-17 17:31:50.663000000 | 0 | 0 | 23539 | 23539 | 64.9 |
| 3 | comments | incremental | SUCCESS | 2018-08-14T15:05:03.142000 | 2026-12-12T15:08:38.701000 | 3 | 3 | 50307 | 50307 | 65.1 |

- **Execução 1 — full inicial:** as 6 coleções, origem = landing = Bronze; watermark gravada só nas incrementais.
- **Execução 2 — incremental sem novidades** (`colecoes = comments,movies`): `qtd_lida_origem = 0`, `SUCCESS`, watermark inalterada.
- **Execução 3 — incremental com dados** (`colecoes = comments`, após inserir 3 comentários com `notebooks/03_inserir_comentarios`):
  lidos e gravados apenas os 3 novos; watermark avançou; a Bronze de `comments` passou de 50304 para 50307 linhas,
  com 50307 `_source_id` distintos (nenhum registro anterior duplicado).
- `duracao_seg` vai do início da extração até o fechamento da linha pela task da Bronze (inclui a espera entre as tasks).

---

## Como executar (Databricks)

### Pré-requisitos
1. Fork deste repositório e **Git folder** no Databricks (Workspace → Create → Git folder).
2. Rodar `notebooks/01_setup_catalogo` (cria catálogo `trabalho_mflix`, schemas, volumes e tabelas de controle).
3. Origem:
   - **MongoDB real** (`origem.modo: mongodb`): rodar `notebooks/00_criar_secret` com a URI no widget.
   - **Modo arquivo** (`origem.modo: arquivo`, padrão): enviar os arquivos de dump para o volume
     `trabalho_mflix.landing.dump_sample_mflix` e conferir com `notebooks/02_preparar_simulacao`.

### Execuções
Criar o Job pela interface (ou a partir de `resources/job_ingestao_mflix.json`) e rodar:

| Execução | Parâmetro `colecoes` | Antes de rodar | Esperado |
|---|---|---|---|
| 1 — full inicial | vazio (todas) | — | 6 coleções `full`, `SUCCESS` |
| 2 — incremental sem novidade | `comments,movies` | — | `incremental`, `qtd_lida_origem = 0`, `SUCCESS` |
| 3 — incremental com dados | `comments` | `notebooks/03_inserir_comentarios` | `qtd_lida_origem` = comentários inseridos, Bronze sem duplicatas |

Depois: `notebooks/04_evidencias` (prints e tabela em Markdown para o PR) e, opcionalmente, `notebooks/05_silver_movies`.

### Testes locais
```bash
pip install -r requirements.txt
pytest -q          # 42 testes; os de Spark precisam de Java e são pulados se o pyspark não existir
```

---

## Sobre o modo `arquivo` (simulação da origem)

O workspace usado é uma conta **trial serverless sem saída para a internet**: a conexão com o MongoDB
retorna `Network is unreachable`. Para executar e evidenciar a pipeline, as coleções exportadas do
MongoDB (Extended JSON, formato do `mongoexport`) ficam num volume e a classe `FileSource` as lê
**devolvendo os mesmos tipos BSON do pymongo** (`ObjectId`, `datetime`) e aplicando o mesmo filtro
`$gt` e a mesma projection. Todo o resto (extração, landing, Auto Loader, controle, reconciliação) é
exatamente o mesmo código. Para usar o MongoDB real basta `origem.modo: mongodb` (ou o parâmetro
`modo_origem=mongodb`) e o secret criado no notebook 00. O `MongoSource` é testado com `mongomock`.

Origem do dump: `movies`, `comments`, `users`, `theaters` e `sessions` vêm do export público do
`sample_mflix` (mesmos volumes do MongoDB da disciplina). `embedded_movies` vem do dataset oficial da
MongoDB no Hugging Face (`MongoDB/embedded_movies`), que tem **1.500 documentos** (o banco da disciplina
tem ~3.500) e foi exportado **sem o campo `_id`**. Como o MongoDB cria o `_id` de todo documento inserido,
o `FileSource` faz o mesmo papel: gera um `ObjectId` determinístico (hash de arquivo + posição), igual em
toda leitura, para não quebrar a idempotência. No modo `mongodb` isso não acontece: o `_id` vem do banco.

Na Execução 3, `notebooks/03_inserir_comentarios` faz `insert_many` no MongoDB (modo mongodb) ou grava
um arquivo `comments_inseridos_<timestamp>.json` no volume do dump (modo arquivo).

---

## Credenciais

- Nenhuma credencial neste código: a URI do MongoDB fica no secret scope `conn-db` (chave
  `cnn-mongodb-sampleflix`), lido com `dbutils.secrets.get`. O notebook 00 recebe a URI por **widget**
  (valor não vai para o Git).
- `config/` só tem o **nome** do scope e da chave.
- Sobre `git log -p | grep -i "password\|uri\|secret\|token"`: as ocorrências nos arquivos deste trabalho
  são nomes de campo/variável (`projecao_excluir: ["password"]`, `secret_scope`, `apiToken()`,
  `source_path`...), não valores. O histórico **herdado do repositório original** (anterior ao fork)
  contém exemplos de conexão em `code-samples/`; esses commits não foram feitos neste trabalho.

---

## Limitações conhecidas
- `movies` incremental por `lastupdated`: documentos sem esse campo entram só na carga full inicial
  (o MongoDB não retorna campo ausente em `$gt`). Exclusões na origem não são propagadas (Bronze append-only);
  aparecem como divergência na reconciliação acumulada.
- O `FileSource` lê os arquivos do dump a cada execução (não tem índice); é uma simulação para o
  ambiente sem internet, não um substituto do banco.
