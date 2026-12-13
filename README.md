
# Ingestão Moderna de Dados — Sample Mflix

Projeto acadêmico da disciplina de Engenharia de Dados — Ingestão Moderna de Dados.

Pipeline genérica e parametrizada para ingestão de documentos do MongoDB Atlas em um Data Lake utilizando Databricks, PySpark, Unity Catalog e Delta Lake.

A solução contempla cargas full e incrementais, idempotência, rastreabilidade, qualidade de dados, tratamento de schema drift, Data Contract, camada Silver, testes automatizados, orquestração e observabilidade.

## Tecnologias

- Python
- PyMongo
- PySpark
- Spark SQL
- MongoDB Atlas
- Delta Lake
- Databricks Serverless
- Unity Catalog
- Lakeflow Jobs
- Databricks AI/BI Dashboards
- Unittest
- YAML e JSON
- Git e GitHub

## Arquitetura

```mermaid
flowchart TD
    A[(MongoDB Atlas)] --> B[Extração PyMongo]
    C[Configuração YAML e JSON] --> B
    D[Databricks Secrets] --> B
    B --> E[Data Contract]
    E --> F[Staging JSONL]
    F --> G[Validação PySpark]
    G -->|Lote aprovado| H[(Bronze Delta)]
    G -->|Lote inválido| I[Reprovação da carga]
    H --> J[Reconciliação]
    J --> K[(Control Ingestion Log)]
    I --> K
    K -->|Watermark persistida| B
    H --> L[Bronze Job]
    H --> M[Normalização Silver]
    M --> N[(Silver Delta)]
    K --> O[Dashboard de observabilidade]
```

A extração é realizada em lotes, com armazenamento intermediário em JSON Lines.

Os documentos são persistidos em tabelas Delta, preservando sua estrutura original após as projeções configuradas e adicionando metadados de rastreabilidade.

## Estrutura do projeto

```text
config/
    pipeline_config.yaml
    collections.json

jobs/
    ingestion_job.py
    bronze_job.py

notebooks/
    setup_secrets.py
    setup_catalog.py
    check_incremental.ipynb
    observability.sql
    silver_movies.ipynb

src/
    __init__.py
    configuration.py
    control.py
    core.py
    extract.py
    load.py
    pipeline.py

tests/
    test_core.py

docs/
    ARQUITETURA.md
    evidencias/

CONTRIBUICOES.md
README.md
```

Os arquivos e exemplos originais do professor foram preservados no repositório, com atualização do documento de arquitetura solicitado para a entrega.

### Justificativa da organização do projeto

A estrutura do projeto foi organizada seguindo os princípios de modularidade, separação de responsabilidades, reutilização de código e facilidade de manutenção.

| Diretório | Responsabilidade | Justificativa |
|---|---|---|
| `config/` | Configurações da pipeline e contratos de dados | Permite alterar parâmetros e adicionar coleções sem modificar a lógica de ingestão. |
| `jobs/` | Pontos de entrada da ingestão e validação | Separa a execução operacional da implementação interna, facilitando a orquestração pelo Lakeflow Jobs. |
| `notebooks/` | Preparação do ambiente, consultas, transformações e observabilidade | Centraliza atividades interativas, administrativas e analíticas do Databricks, sem misturá-las com o núcleo da pipeline. |
| `src/` | Implementação da lógica de negócio | Concentra componentes reutilizáveis e independentes dos notebooks de execução. |
| `tests/` | Testes automatizados | Permite validar as funcionalidades isoladamente e identificar regressões. |
| `docs/` | Documentação técnica e arquitetura | Centraliza as decisões técnicas e facilita a compreensão e manutenção do projeto. |
| `docs/evidencias/` | Evidências das execuções e validações | Permite comprovar os resultados experimentais e o atendimento aos requisitos da atividade. |

### Organização interna do código-fonte

O diretório `src/` foi dividido em módulos com responsabilidades específicas:

| Módulo | Responsabilidade |
|---|---|
| `configuration.py` | Carregamento das configurações YAML e JSON e seleção das coleções. |
| `core.py` | Funções auxiliares, geração de hashes, watermarks e validação das configurações. |
| `extract.py` | Extração dos documentos, validação do Data Contract, serialização, staging e retry. |
| `load.py` | Processamento com PySpark, persistência Delta, qualidade e reconciliação. |
| `control.py` | Registro de auditoria e recuperação das watermarks. |
| `pipeline.py` | Coordenação dos componentes e tratamento do ciclo de ingestão. |
| `__init__.py` | Identificação do diretório como pacote Python. |

### Motivação arquitetural

A decisão de separar o código-fonte dos notebooks evita a concentração de toda a lógica em um único notebook monolítico.

Essa organização proporciona:

- Maior facilidade de manutenção e identificação de erros.
- Reutilização da mesma pipeline para diferentes coleções.
- Independência entre configurações e implementação.
- Redução da duplicação de código.
- Facilidade para realizar testes automatizados.
- Integração com mecanismos de orquestração.
- Melhor rastreabilidade das alterações por meio do Git.
- Possibilidade de expansão para novas fontes e transformações.

Optou-se por uma arquitetura modular simples, proporcional ao escopo acadêmico, evitando abstrações e dependências desnecessárias.

Os arquivos originais disponibilizados pelo professor foram preservados, com atualização da documentação de arquitetura conforme solicitado na atividade.

## Estratégias de ingestão

| Coleção | Modo de carga | Watermark |
|---|---|---|
| movies | Full | — |
| comments | Incremental | date |
| users | Full | — |
| theaters | Full | — |
| sessions | Full | — |
| embedded_movies | Full | — |

Todas as coleções utilizam a mesma implementação de ingestão.

Os parâmetros são definidos externamente em `config/pipeline_config.yaml` e `config/collections.json`.

Na primeira execução, a coleção comments é carregada integralmente devido à ausência de uma watermark anterior.

## Atendimento aos requisitos obrigatórios

| Requisito | Implementação |
|---|---|
| R1 — Pipeline parametrizada | Configuração YAML/JSON e componentes reutilizáveis |
| R2 — Otimização | Batch, projection, pushdown, pooling, retry e controle de paralelismo |
| R3 — Full e incremental | Watermark persistida e carga idempotente |
| R4 — Metadados | Identificação, timestamp UTC, origem, tipo e data de ingestão |
| R5 — Controle | Log persistente por execução e coleção |
| R6 — Bronze | Delta Lake com MERGE exclusivamente para inserção |
| R7 — Schema drift | Canonical Extended JSON e rescue BSON |
| R8 — Qualidade | Reconciliação, contagens, chaves nulas e duplicidades |

## Otimização da ingestão

A solução implementa as seguintes estratégias:

- Batch size de 500 documentos, reduzindo a necessidade de transferências individuais.
- Projection na origem, evitando a transferência de campos excluídos.
- Predicate pushdown no MongoDB para cargas incrementais, utilizando o filtro de watermark.
- Reutilização da conexão e pool de conexões do PyMongo.
- Retry com backoff exponencial, limitado a três tentativas de extração.
- Controle de paralelismo mediante configuração de partições por coleção.
- Escrita progressiva no staging, evitando acumular coleções completas na memória do driver.
- MERGE por coleção, evitando operações individuais de escrita no Delta Lake.

O processamento permanece adequado ao volume acadêmico utilizado. Não foram realizados benchmarks comparativos para quantificar ganhos isolados de cada técnica.

## Idempotência

A persistência utiliza MERGE exclusivamente para inserção, considerando a combinação de `_source_id` e `_record_hash`.

Documentos idênticos não são inseridos novamente.

Alterações no conteúdo geram novas versões quando a combinação de identificador e hash ainda não existe no destino.

Essa estratégia preserva estados distintos dos documentos, sem atualizar ou excluir registros anteriores da Bronze.

## Carga incremental

A coleção comments utiliza o campo date como watermark.

A última watermark bem-sucedida é recuperada da tabela de controle.

São extraídos documentos cuja data seja estritamente superior à watermark anterior.

A watermark somente avança após a conclusão bem-sucedida das validações e da reconciliação.

Quando não existem novos documentos, a execução registra sucesso com zero inserções e mantém a watermark anterior.

## Schema drift

Os documentos são armazenados em Canonical Extended JSON, permitindo preservar:

- Estruturas aninhadas.
- Arrays.
- Campos novos.
- Diferenças de tipos entre documentos.
- Tipos BSON.

Registros com problemas de serialização possuem tratamento de rescue em BSON, quando possível.

A representação alternativa é armazenada em `_rescue_bson_base64`, acompanhada do motivo em `_quarantine_reason`.

Caso nem a representação BSON possa ser produzida, a extração falha explicitamente, sem ignorar silenciosamente o documento.

## Segurança

As credenciais são recuperadas exclusivamente por meio do Databricks Secrets durante a execução da pipeline.

As projeções exigidas pela atividade excluem:

| Coleção | Campo excluído |
|---|---|
| users | password |
| sessions | jwt |
| embedded_movies | plot_embedding |

Essas exclusões protegem informações sensíveis e evitam transferências desnecessárias.

As mensagens de auditoria não incluem a URI de conexão ou os valores dos documentos que violam o contrato.

O staging e as tabelas devem possuir permissões de acesso restritas, pois outros dados pessoais podem permanecer nos documentos.

## Metadados e rastreabilidade

| Coluna | Finalidade |
|---|---|
| _source_id | Identificador original |
| body | Documento em Canonical Extended JSON |
| _record_hash | Hash SHA-256 do conteúdo |
| _source_watermark | Watermark do documento |
| _rescue_bson_base64 | Representação alternativa em BSON |
| _quarantine_reason | Motivo da sinalização |
| _ingestion_id | UUID da execução |
| _ingestion_timestamp | Timestamp de ingestão em UTC |
| _source_path | Identificação da origem |
| _load_type | Tipo de carga |
| _ingestion_date | Data de ingestão e particionamento |

As tabelas Bronze são armazenadas em Delta Lake e particionadas por `_ingestion_date`.

## Controle e qualidade

A tabela `bronze.sample_mflix.control_ingestion_log` registra:

- Identificador da execução.
- Banco, coleção e destino.
- Modo de carga.
- Watermarks inicial e final.
- Contagens de origem, staging e destino, conforme as métricas disponíveis.
- Registros inseridos e anteriormente existentes.
- Contagens acumuladas.
- Percentual de identificadores nulos.
- Duplicidades por identificador no lote.
- Registros sinalizados para quarentena.
- Horário de início e término.
- Duração.
- Status e mensagem de erro.

Os status possíveis são SUCCESS, FAILED e PARTIAL.

A política de qualidade adota tolerância zero para as divergências de contagem, identificadores nulos, duplicidades no lote e payloads sem representação válida.

A reconciliação verifica a cobertura dos registros por identificador e hash, além das contagens acumuladas.

## Data Contract

Os contratos das seis coleções estão definidos em `config/collections.json`.

| Coleção | Campos obrigatórios | Campos opcionais validados |
|---|---|---|
| movies | _id | title, cast, genres, imdb, tomatoes |
| comments | _id, date | movie_id, name, email, text |
| users | _id | name, email |
| theaters | _id | theaterId, location |
| sessions | _id | user_id |
| embedded_movies | _id | title, plot, genres |

Regras aplicadas:

- Campos obrigatórios não podem estar ausentes ou nulos.
- Campos opcionais são validados quando possuem valores não nulos.
- Novos campos são aceitos.
- Os tipos são verificados antes da serialização do documento.
- A watermark incremental deve possuir tipo datetime.
- Documentos que violam o contrato são sinalizados no staging.
- Lotes com violações contratuais são reprovados antes do MERGE.
- A watermark permanece inalterada em cargas reprovadas.

O contrato é validado durante cada execução, sem exigir uma segunda leitura dos documentos no MongoDB.

## Camada Silver

O notebook `notebooks/silver_movies` realiza a normalização da coleção movies.

São produzidas três tabelas Delta:

| Tabela | Finalidade |
|---|---|
| silver.sample_mflix.movies | Filmes normalizados e deduplicados |
| silver.sample_mflix.movie_cast | Relacionamentos entre filmes e atores |
| silver.sample_mflix.movie_genres | Relacionamentos entre filmes e gêneros |

A transformação utiliza:

- ROW_NUMBER para selecionar o registro ingerido mais recentemente por identificador.
- Conversão dos tipos numéricos do Extended JSON.
- Achatamento dos campos de avaliação do IMDb e Rotten Tomatoes.
- TRY_CAST para tratar valores incompatíveis.
- EXPLODE dos arrays de atores e gêneros.
- DISTINCT nas tabelas de relacionamento.

A separação dos arrays em tabelas próprias evita a multiplicação cartesiana entre atores e gêneros.

A Silver é reconstruída a partir da Bronze, sem modificar os documentos brutos.

## Orquestração

O Lakeflow Job `mflix_ingestion_pipeline` possui duas tarefas:

1. `ingestao_bronze`: executa a pipeline de ingestão.
2. `validacao_qualidade`: valida os resultados e as tabelas Bronze.

A segunda tarefa depende do sucesso da primeira e recebe dinamicamente o identificador da execução:

`{{tasks.ingestao_bronze.values.ingestion_id}}`

Configuração utilizada na demonstração:

- Compute Serverless.
- Agendamento diário às 08h.
- Fuso America/Fortaleza.
- Política de retry com otimização automática do Serverless.
- Intervalo de retry de 60 segundos na tarefa de validação.
- Máximo de uma execução concorrente.
- Notificação em caso de falha.

A configuração do Job pode ser reproduzida no Databricks utilizando os notebooks versionados.

## Observabilidade

O dashboard `Sample Mflix | Pipeline Monitoring` utiliza a tabela de controle como fonte de dados.

Indicadores disponibilizados:

- Total de documentos ingeridos.
- Total de execuções.
- Taxa de sucesso.
- Taxa de falha.
- Volume ingerido por dia.
- Duração média das cargas por dia.
- Taxa de falha por dia.
- Volume por coleção.

O dashboard foi publicado utilizando permissões individuais de acesso aos dados.

O notebook `notebooks/observability` disponibiliza consultas SQL complementares de auditoria, reconciliação e qualidade.

## Como executar

### 1. Preparar o ambiente

Conecte o repositório ao Databricks utilizando um Git Folder.

Utilize um ambiente Serverless com acesso ao Unity Catalog.

Configure ou solicite acesso ao secret scope `conn-db` e à chave `cnn-mongodb-sampleflix`.

A URI do MongoDB deve ser cadastrada de forma segura, fora do código-fonte.

Execute:

- `notebooks/setup_secrets`
- `notebooks/setup_catalog`

O primeiro notebook verifica o secret existente e a conexão com o MongoDB.

O segundo prepara o catálogo, o schema e o volume de staging.

### 2. Executar a ingestão

Abra `jobs/ingestion_job`.

| Parâmetro | Valor |
|---|---|
| project_root | Caminho absoluto do projeto no Workspace |
| config_file | collections.json |
| collection | all ou nome da coleção |

Execute as células em ordem.

Guarde o ingestion_id retornado.

### 3. Executar a validação Bronze

Abra `jobs/bronze_job`.

Informe os mesmos parâmetros da ingestão e o respectivo ingestion_id.

Execute as células de validação.

### 4. Executar a Silver

Abra `notebooks/silver_movies`.

Execute as células em ordem para criar as tabelas Silver e visualizar as métricas de validação.

### 5. Consultar a observabilidade

Execute `notebooks/observability` ou acesse o dashboard publicado no Workspace.

### 6. Executar a orquestração

Configure o Lakeflow Job com os notebooks e parâmetros descritos anteriormente.

Para a execução automatizada demonstrada, utilize a coleção comments.

## Resultados experimentais

### Execução 01 — Carga inicial

Data: 12/12/2026.

Ingestion ID:

`e8e1972b-2efe-4932-8860-ce05905ae43a`

| Coleção | Registros lidos | Registros gravados |
|---|---:|---:|
| movies | 23.539 | 23.539 |
| comments | 50.320 | 50.320 |
| users | 185 | 185 |
| theaters | 1.564 | 1.564 |
| sessions | 1 | 1 |
| embedded_movies | 1.500 | 1.500 |
| Total | 77.109 | 77.109 |

Todas as coleções retornaram SUCCESS.

### Execuções 02 e 03 — Validação incremental

| Indicador | Execução 01 | Execução 02 | Execução 03 |
|---|---:|---:|---:|
| Comentários lidos | 50.320 | 0 | 2 |
| Comentários gravados | 50.320 | 0 | 2 |
| Total acumulado | 50.320 | 50.320 | 50.322 |
| Status | SUCCESS | SUCCESS | SUCCESS |

Execução 02:

`c10ad00e-3d15-41c6-9b83-baeda193803e`

Execução 03:

`9da3bb6a-fe9e-4d76-8b1a-ace9f2990b09`

### Evolução da watermark

| Execução | Watermark final UTC |
|---|---|
| 01 | 2026-08-31T05:45:50.889+00:00 |
| 02 | 2026-08-31T05:45:50.889+00:00 |
| 03 | 2026-12-12T13:19:13.704+00:00 |

A terceira execução identificou dois novos comentários existentes no banco compartilhado da disciplina.

Não foram realizadas inserções manuais pelo grupo, evitando alterações não autorizadas na origem.

Ao final dos três cenários obrigatórios, a Bronze possuía 77.111 registros.

### Validação de idempotência

Uma nova carga full da coleção users foi executada:

`4b838c81-4ded-461a-80d5-768846509afa`

| Indicador | Resultado |
|---|---:|
| Documentos lidos | 185 |
| Documentos gravados | 0 |
| Documentos anteriormente existentes | 185 |
| Total acumulado | 185 |
| Identificadores nulos | 0 |
| Duplicidades no lote | 0 |

Status: SUCCESS.

### Resultado da orquestração

A execução demonstrativa do Lakeflow Job em 13/12/2026 concluiu as duas tarefas com sucesso.

Tempo total observado: aproximadamente 1 minuto e 26 segundos.

### Resultado da camada Silver

| Tabela | Registros | Filmes distintos |
|---|---:|---:|
| movies | 23.539 | 23.539 |
| movie_cast | 90.953 | 23.149 |
| movie_genres | 49.781 | 23.423 |

Total de registros materializados nas três tabelas: 164.273.

| Validação | Resultado |
|---|---:|
| Filmes | 23.539 |
| Identificadores únicos | 23.539 |
| Duplicidades | 0 |
| Ano preenchido | 23.502 |
| Avaliação IMDb preenchida | 23.478 |
| Avaliação Rotten Tomatoes preenchida | 20.564 |

Valores ausentes ou incompatíveis permanecem nulos na Silver, sem modificação da Bronze.

### Validação integrada do Data Contract

Data: 13/12/2026.

Ingestion ID:

`647cbcf5-0ac0-455a-a4cf-0467a3e062db`

| Coleção | Lidos | Inseridos | Existentes no lote | Acumulado | Status |
|---|---:|---:|---:|---:|---|
| movies | 23.539 | 0 | 23.539 | 23.539 | SUCCESS |
| comments | 0 | 0 | 0 | 50.325 | SUCCESS |
| users | 185 | 0 | 185 | 185 | SUCCESS |
| theaters | 1.564 | 0 | 1.564 | 1.564 | SUCCESS |
| sessions | 1 | 0 | 1 | 1 | SUCCESS |
| embedded_movies | 1.500 | 0 | 1.500 | 1.500 | SUCCESS |
| Total | 26.789 | 0 | 26.789 | 77.114 | — |

Resultados:

- Seis coleções executadas com sucesso.
- 26.789 documentos efetivamente validados.
- Zero violações contratuais.
- Zero novos registros inseridos.
- Zero identificadores nulos nos lotes.
- Zero duplicidades por identificador nos lotes.

O resultado também reforça a idempotência das cinco coleções full.

A coleção comments não apresentou documentos novos nessa execução. Suas regras contratuais foram exercitadas nos testes unitários e na validação da configuração, mas não sobre novos documentos reais nessa rodada.

## Testes automatizados

A suíte contém 22 testes unitários que verificam:

- Geração e diferenciação de hashes.
- Preservação de tipos BSON.
- Cargas full e incrementais.
- Watermark e UTC.
- Configuração e seleção de coleções.
- Schema drift.
- Identificadores ausentes.
- Rescue BSON.
- Falhas de serialização.
- Data Contract.
- Evolução de schema.

Para executar a partir da raiz do projeto:

```bash
python -m pip install pymongo pyyaml
python -B -m unittest discover -s tests -v
```

Resultado observado em 13/12/2026:

```text
Ran 22 tests in 0.094s

OK
```

Todos os 22 testes foram aprovados.

Os testes unitários são independentes da conexão com o MongoDB e não exigem execução do Spark.

## Funcionalidades bônus implementadas

| Funcionalidade | Pontuação prevista |
|---|---:|
| Orquestração de Jobs | 4 |
| Camada Silver | 4 |
| Dashboard de observabilidade | 3 |
| Testes automatizados | 3 |
| Data Contract | 3 |
| Total potencial | 17 |

A atividade estabelece um limite de 15 pontos bônus.

A pontuação definitiva está sujeita à avaliação do professor.

## Limitações conhecidas

- Documentos atrasados com data igual ou anterior à watermark não são capturados automaticamente.
- Documentos excluídos pelo filtro incremental não são avaliados pelo Data Contract naquela execução.
- Alterações e exclusões na origem não são integralmente capturadas como em uma solução CDC.
- A deduplicação preserva estados distintos, mas não todos os eventos de alteração.
- A extração ocorre no driver, sendo adequada ao volume acadêmico utilizado.
- As projeções impedem que a Bronze seja considerada um backup integral da origem.
- A leitura do MongoDB e a contagem de origem não constituem um snapshot transacional único.
- A reconciliação acumulada por contagem não comprova individualmente a presença de todos os identificadores da origem.
- A gravação dos dados e do log ocorre em transações distintas.
- A pipeline deve ser executada sem concorrência.
- Os arquivos de staging exigem uma política de retenção.
- A Silver seleciona a versão mais recentemente ingerida, não necessariamente a última alteração cronológica na origem.
- Documentos resgatados exclusivamente em BSON não são normalizados pela implementação atual da Silver.
- O dashboard e o Lakeflow Job são recursos do Workspace, cuja configuração deve ser reproduzida em outros ambientes.
- A rejeição de documentos inválidos foi exercitada por testes unitários das regras, sem injetar dados inválidos no banco compartilhado.

## Evidências e documentação

- [Arquitetura da solução](docs/ARQUITETURA.md)
- [Evidências de execução](docs/evidencias/)
- [Contribuições individuais](CONTRIBUICOES.md)

## Referência

[Repositório original da disciplina](https://github.com/leivio/T4-INGESTAO-MODERNA-DADOS-)
