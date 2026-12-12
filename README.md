# Ingestão sample_mflix → Bronze (Databricks)

Trabalho final da disciplina **Ingestão Moderna de Dados** — Especialização em Engenharia de Dados (UNIFOR).

Pipeline que extrai as **6 coleções** do banco `sample_mflix` (MongoDB) e as grava na **camada Bronze** em Delta Lake,
com **um único código parametrizado**, carga **full** e **incremental com watermark persistida**, **idempotência**,
**rastreabilidade** por registro e uma **tabela de controle** de execuções com validações de qualidade.

---

## Arquitetura

```mermaid
flowchart LR
    subgraph ORIGEM
        M[(MongoDB<br/>sample_mflix)]
    end

    subgraph DATABRICKS["Databricks — Unity Catalog (meucatalogo)"]
        direction TB
        CFG[/"config/collections.json"/]
        SEC[["Secrets<br/>conn-db"]]
        J["jobs/ingestion_job<br/>extract → load → control"]
        B[("bronze.&lt;coleção&gt;<br/>Delta, particionada por _ingestion_date")]
        C[("bronze.control_ingestion_log")]
        CFG --> J
        SEC --> J
        J --> B
        J --> C
    end

    M -->|"pymongo: projeção, filtro de watermark,<br/>lotes de 5.000"| J
```

**Fluxo de uma execução:** o job lê a configuração, gera um `RUN_ID`, abre **uma** conexão com o MongoDB e, para cada coleção:

1. **Extract** — lê a watermark da última execução bem-sucedida, consulta o MongoDB com projeção e filtro, e entrega os documentos em lotes;
2. **Load** — grava cada lote na tabela Bronze com as colunas de rastreabilidade;
3. **Control** — valida o que foi gravado e registra uma linha na `control_ingestion_log`.

---

## Estrutura do repositório

```
.
├── README.md
├── config/
│   └── collections.json              ← parâmetros por coleção (sem credenciais)
├── jobs/
│   └── ingestion_job                 ← a pipeline (extract / load / control)
├── notebooks/
│   ├── 00_criar_secret               ← cria o secret da conexão (valor digitado em widget)
│   ├── setup                         ← cria a tabela de controle e as tabelas Bronze
│   └── 01_desenvolvimento_evidencias ← testes, execuções e conferências usados no desenvolvimento
├── docs/
│   ├── ARQUITETURA.md
│   ├── SAMPLE_MFLIX.md
│   └── evidencias/
│       ├── README.md                                  ← o que cada evidência prova
│       ├── execucao_01_full_load.csv / .png
│       ├── execucao_02_incremental_sem_novidades.csv / .png
│       └── execucao_03_incremental_com_dados.csv / .png
nenhum duplicado; origem = destino
└── CONTRIBUICOES.md
```

---

## Como executar

1. **Secret (uma vez):** abra `notebooks/00_criar_secret`, digite a string de conexão no campo `mongo_uri` e rode.
   A conexão fica no Databricks Secrets (`conn-db` / `cnn-mongodb-sampleflix`) e **nunca** aparece no código.
2. **Setup (uma vez, pode repetir):** rode `notebooks/setup`. Cria `meucatalogo.bronze.control_ingestion_log` e as 6 tabelas Bronze.
3. **Pipeline:** rode `jobs/ingestion_job` inteiro (**Run all**). Cada execução processa todas as coleções da configuração.

Para incluir uma nova coleção, basta acrescentar uma linha em `config/collections.json` — nenhuma linha de código muda.

---

## Decisões técnicas

### Configuração externalizada (R1)

Tudo que varia entre coleções está em `config/collections.json`: `collection`, `modo_carga`, `campo_watermark`, `projecao` e `destino`.
Parâmetros gerais (`database`, `catalogo`, `batch_size`, `limiar_divergencia_pct` e a **localização** do secret) ficam no bloco `pipeline`.
O código não contém nomes de coleção. As funções são separadas por responsabilidade: `extrair` (extract), `gravar` / `limpar_carga_do_dia` (load),
`ler_watermark` / `validar` / `decidir_status` / `registrar` (control), orquestradas por `processar_colecao`.

### Modos de carga por coleção (R3)

| Coleção | Modo | Watermark | Justificativa |
|---|---|---|---|
| `movies` | full | — | volume moderado; `lastupdated` é string e pouco confiável como watermark |
| `comments` | **incremental** | `date` | maior coleção; `date` é ISODate nativo, ideal para watermark |
| `users` | full | — | pequena (dimensão) |
| `theaters` | full | — | pequena e estável |
| `sessions` | full | — | quase vazia; o pipeline trata contagem 0 sem erro |
| `embedded_movies` | full | — | volume pequeno após excluir o vetor de embedding |

**Watermark persistida:** a cada execução, o maior valor de `date` lido é gravado em `watermark_final` na `control_ingestion_log`.
A execução seguinte parte do `watermark_final` da **última execução com `SUCCESS`** daquela coleção — uma falha nunca avança a watermark.
Quando não há documentos novos, a watermark é mantida.

### Idempotência (R3)

| Modo | Estratégia |
|---|---|
| full | antes de gravar, remove apenas a carga **do dia** daquela coleção (`DELETE ... WHERE _ingestion_date = current_date()`) e regrava. Rodar duas vezes no mesmo dia produz o mesmo resultado; cargas de dias anteriores permanecem como histórico (estratégia de **partição sobrescrita**). |
| incremental | `MERGE ... WHEN NOT MATCHED THEN INSERT` por `_source_id`: um documento já presente na Bronze nunca é inserido de novo, mesmo que seja lido outra vez (por exemplo, ao repetir uma execução que falhou no meio). |

### Camada Bronze fiel à origem e schema drift (R6, R7)

Todas as tabelas Bronze têm o **mesmo formato**: `_source_id` (o `_id` do MongoDB), `body` (o **documento inteiro em JSON**) e as colunas de rastreabilidade.

- **Por que JSON em texto:** documentos de uma mesma coleção NoSQL têm campos e tipos diferentes. Na análise da coleção `movies` (atividade da aula 5),
  o campo `year` tinha 23.502 valores `int` e 37 `string` (`"2006è2012"`), e `imdb.rating` misturava `double`, `int` e 61 strings vazias.
  Uma inferência de schema por amostragem tipou `year` como número e **anulou silenciosamente** os 37 valores em texto.
  Gravando o documento como veio, **campo novo, campo ausente ou tipo divergente entram sem perda e sem quebrar a pipeline**; nenhum registro é descartado.
- **Impacto na Silver:** a tipagem e o achatamento passam a ser feitos na Silver, com `from_json` e schema explícito, onde os registros que não convertem podem ser isolados.
- **Formato:** Delta Lake, append por lote, particionado por `_ingestion_date`.
- **Exclusões na projeção** (não são "por conveniência"):
  `users.password` (hash de senha), `sessions.jwt` (token ativo) e `embedded_movies.plot_embedding` (vetor de ~1.536 floats, ~12 KB por documento).
  Todos os demais campos, inclusive `fullplot` e `poster`, são preservados.

### Rastreabilidade (R4)

| Coluna | Conteúdo |
|---|---|
| `_ingestion_id` | UUID da execução (`RUN_ID`), o mesmo da linha na tabela de controle |
| `_ingestion_timestamp` | timestamp UTC da gravação |
| `_source_path` | `mongodb_atlas/sample_mflix/<coleção>` |
| `_load_type` | `full` ou `incremental` |
| `_ingestion_date` | data (UTC) da carga — coluna de partição |

### Boas práticas de recursos (R2)

| Técnica | Como foi aplicada |
|---|---|
| Leitura em lotes | `find(..., batch_size=5000)` e gerador com `yield`: no máximo 5.000 documentos em memória por vez |
| Projection / pushdown | projeção e filtro de watermark executados **no MongoDB**; só trafega o necessário |
| Reuso de conexão | um único `MongoClient` (com `with`, fechado ao final) para todas as coleções da execução |
| Controle de arquivos no destino | `coalesce(1)` por lote: um arquivo por lote, evitando *small files* |
| Sem `collect()` / `toPandas()` / `list(cursor)` em coleções | o cursor é consumido em lotes; `toPandas()` aparece apenas no notebook de desenvolvimento, sobre o log de uma execução (6 linhas) |

### Tabela de controle (R5) e qualidade (R8)

`bronze.control_ingestion_log` recebe **uma linha por coleção por execução**, inclusive em caso de falha:
`_ingestion_id`, `collection`, `load_type`, `watermark_inicial`, `watermark_final`, `qtd_lida_origem`, `qtd_gravada_destino`,
`qtd_source_id_nulo`, `qtd_source_id_duplicado`, `start_time`, `end_time`, `duracao_seg`, `status`, `mensagem_erro`.

Validações ao final de cada coleção, sobre os registros **desta execução**:

- contagem lida na origem × gravada no destino;
- `_source_id` nulo (nunca permitido);
- `_source_id` duplicado dentro do lote.

**Limiar:** `limiar_divergencia_pct = 0`. Para uma camada que deve ser cópia fiel da origem, qualquer divergência é tratada como problema:
a coleção é marcada `PARTIAL` se houver nulo, duplicado ou diferença entre lido e gravado; `FAILED` se ocorrer exceção (a pipeline segue para as demais coleções).
Execução sem documentos novos (`qtd_lida_origem = 0`) é `SUCCESS`.

---

## Evidências

Arquivos em [`docs/evidencias/`](docs/evidencias/) — um CSV e um print por execução.

| Execução | `_ingestion_id` | Resultado |
|---|---|---|
| 1 — full inicial | `bba4ede1-4d20-4821-b27d-0adf4da9239f` | 6 coleções `SUCCESS`; `comments` carregada inteira (50.320) e watermark `2026-08-31T05:45:50.889000` |
| 2 — incremental sem novidades | ver CSV | `comments`: `qtd_lida_origem = 0`, `SUCCESS`, watermark mantida; coleções full com as mesmas contagens (sem duplicar) |
| 3 — incremental com dados novos | `33ae4148-bad3-49ef-bde5-38262f6f0c4a` | 3 comentários inseridos no MongoDB → `comments`: 3 lidos, 3 gravados |

**Volumes por coleção (medidos):**

| Coleção | Lidos / gravados |
|---|---|
| `movies` | 23.539 |
| `comments` | 50.320 (+3 na execução 3) |
| `users` | 185 |
| `theaters` | 1.564 |
| `sessions` | 1 |
| `embedded_movies` | 1.500 |

**Conferência final** (após a execução 3): os 3 `_id` inseridos estão na Bronze com o `_ingestion_id` da execução 3;
`comments` tem 50.323 linhas e 50.323 `_source_id` distintos (0 duplicados); o MongoDB tem 50.323 documentos — origem e destino batem.

---

## Limitações conhecidas

- **Volumes diferentes da documentação:** o servidor MongoDB da turma não é uma cópia intocada do dataset (por exemplo, `movies` tem 23.539 documentos, não ~21.000;
  `embedded_movies` tem 1.500, não ~3.500; há comentários com data em 2026). As validações usam sempre a contagem **real** da origem.
- **Servidor compartilhado:** comentários inseridos por outros alunos após a watermark também são carregados — comportamento correto da carga incremental.
- **Watermark com `$gt`:** um documento gravado na origem com `date` **exatamente igual** à watermark, depois da execução, não seria lido.
  Como o `MERGE` já impede duplicação, trocar para `$gte` eliminaria esse risco sem efeito colateral.
- **Watermark apenas para campos de data:** a conversão usa `datetime.fromisoformat`; tornar `movies` incremental por `lastupdated` (string) exigiria tratar o tipo do campo.
- **Retry:** não há *retry com backoff* explícito; falhas de rede são absorvidas pelo `retryReads` do pymongo, e uma coleção que falha é registrada como `FAILED`
  e pode ser reprocessada com segurança graças à idempotência.
- **Desserialização:** tipos BSON (`ObjectId`, datas) são convertidos para texto no JSON (`default=str`); a Silver deve reconverter.
