
# Arquitetura — Ingestão Sample Mflix

## 1. Visão geral

A solução implementa uma arquitetura de ingestão parametrizada para extrair documentos do MongoDB Atlas e materializá-los em tabelas Delta Lake no Databricks.

A arquitetura utiliza os princípios das camadas Bronze e Silver, com separação entre extração, persistência, qualidade, governança, transformação e observabilidade.

A Bronze preserva os documentos após as projeções exigidas pela atividade. A Silver disponibiliza estruturas normalizadas para consumo analítico.

## 2. Diagrama da arquitetura

```mermaid
flowchart TD

    subgraph SOURCE["Origem"]
        A[(MongoDB Atlas - sample_mflix)]
    end

    subgraph CONFIG["Configuração e segurança"]
        B[Pipeline Config - YAML]
        C[Collections e Data Contract - JSON]
        D[Databricks Secrets]
    end

    subgraph INGESTION["Pipeline de ingestão"]
        E[Extract - PyMongo]
        F[Validação do Data Contract]
        G[Staging - JSON Lines]
        H[Qualidade - PySpark]
        I[Load - MERGE INSERT]
        X[Reprovação do lote]
        E --> F --> G --> H
        H -->|Aprovado| I
        H -->|Reprovado| X
    end

    subgraph BRONZE["Unity Catalog - Bronze"]
        J[(Tabelas Delta Bronze)]
        K[(Control Ingestion Log)]
    end

    subgraph SILVER["Unity Catalog - Silver"]
        L[Normalização e deduplicação]
        M[(movies)]
        N[(movie_cast)]
        O[(movie_genres)]
        L --> M
        L --> N
        L --> O
    end

    subgraph MONITORING["Qualidade e observabilidade"]
        P[Bronze Job]
        Q[Observability SQL]
        R[Dashboard AI/BI]
    end

    subgraph ORCHESTRATION["Lakeflow Jobs"]
        S[ingestao_bronze]
        T[validacao_qualidade]
        S -->|ingestion_id| T
    end

    A --> E
    B --> E
    C --> E
    C --> F
    D --> E

    I --> J
    I -->|Reconciliação| K
    X -->|Registro de falha| K
    K -->|Última watermark válida| E

    J --> P
    K --> P

    K --> Q
    K --> R

    J --> L

    S -.-> E
    T -.-> P
```

O diagrama representa a arquitetura lógica.

A camada Silver é executada separadamente e não integra as duas tarefas do Job demonstrativo.

## 3. Fluxo de ingestão

1. Carregamento e validação das configurações externas.
2. Recuperação segura da credencial do MongoDB.
3. Recuperação da última watermark bem-sucedida, quando aplicável.
4. Construção da consulta e das projeções de origem.
5. Extração progressiva dos documentos com PyMongo.
6. Validação dos documentos conforme o Data Contract.
7. Serialização em Canonical Extended JSON ou rescue BSON.
8. Escrita progressiva no volume de staging.
9. Leitura do staging utilizando PySpark.
10. Verificação das métricas de qualidade.
11. Reprovação do lote caso existam violações contratuais ou divergências impeditivas.
12. Persistência Delta utilizando MERGE exclusivamente para inserção.
13. Reconciliação dos registros entre origem e destino.
14. Registro das métricas, status e duração.
15. Atualização da watermark apenas em caso de sucesso.

## 4. Organização do Unity Catalog

```text
bronze/
└── sample_mflix/
    ├── staging
    ├── movies
    ├── comments
    ├── users
    ├── theaters
    ├── sessions
    ├── embedded_movies
    └── control_ingestion_log

silver/
└── sample_mflix/
    ├── movies
    ├── movie_cast
    └── movie_genres
```

O staging utiliza um Unity Catalog Volume.

As tabelas de ingestão Bronze utilizam Delta Lake e particionamento por `_ingestion_date`.

As tabelas Silver também utilizam Delta Lake e são reconstruídas pelo notebook de normalização.

## 5. Responsabilidades dos componentes

| Componente | Responsabilidade |
|---|---|
| configuration.py | Carregamento e seleção das configurações |
| core.py | Hash, watermark e validações de configuração |
| extract.py | Extração, Data Contract, serialização, staging e retry |
| load.py | Leitura do staging, qualidade, MERGE e reconciliação |
| control.py | Auditoria e persistência da watermark |
| pipeline.py | Orquestração lógica da ingestão |
| ingestion_job | Execução parametrizada |
| bronze_job | Validação posterior das cargas |
| silver_movies | Normalização analítica da coleção movies |
| observability | Consultas de monitoramento |
| Dashboard AI/BI | Visualização das métricas operacionais |
| test_core.py | Testes automatizados independentes do Spark |

## 6. Estratégias de carga

### Full

As coleções configuradas em modo full são consultadas integralmente.

Os registros são comparados com a Bronze utilizando identificador e hash do conteúdo.

Documentos previamente existentes não são inseridos novamente.

### Incremental

A coleção comments utiliza o campo date.

A watermark é recuperada dos registros SUCCESS da tabela de controle.

A consulta seleciona documentos com data estritamente superior à watermark anterior.

Na ausência de uma watermark, a coleção é extraída integralmente.

### Idempotência

A chave lógica de persistência é composta por:

- `_source_id`
- `_record_hash`

O MERGE utiliza apenas a cláusula WHEN NOT MATCHED THEN INSERT.

Não são executados UPDATE ou DELETE sobre os documentos previamente materializados na Bronze.

## 7. Otimização

| Técnica | Aplicação |
|---|---|
| Batch | Cursor com batch size de 500 documentos |
| Projection | Exclusão de campos diretamente no MongoDB |
| Predicate pushdown | Filtro incremental aplicado na origem |
| Connection pooling | Reutilização do MongoClient |
| Retry | Até três tentativas com backoff exponencial |
| Paralelismo | Reparticionamento configurável por coleção |
| Streaming para staging | Escrita progressiva em JSONL |
| Persistência em lote | MERGE por coleção |

A extração não utiliza collect para materializar coleções completas na memória do driver.

As pequenas agregações e consultas de controle são utilizadas para obter métricas consolidadas.

## 8. Data Contract e evolução de schema

Os contratos estão declarados no arquivo `config/collections.json`.

Cada coleção possui:

- Campos obrigatórios.
- Campos opcionais.
- Tipos esperados.

O módulo core valida a estrutura dos contratos.

O módulo extract valida os documentos efetivamente extraídos.

Campos adicionais são aceitos, preservando a flexibilidade do MongoDB.

A ausência de um campo opcional não constitui violação contratual.

Campos opcionais não nulos com tipos incompatíveis são sinalizados.

Um documento que viole o contrato continua representado no staging sempre que sua serialização for possível.

O lote é reprovado antes do MERGE, e a watermark não avança.

A implementação não altera o schema do MongoDB nem cria regras de validação na origem.

## 9. Schema drift e rescue

O campo body utiliza Canonical Extended JSON para preservar os tipos e estruturas dos documentos BSON.

Essa representação permite que alterações de schema sejam absorvidas sem adicionar colunas físicas à Bronze para cada novo atributo.

Se ocorrer uma falha de serialização compatível com o mecanismo de recuperação:

1. O documento é serializado em BSON.
2. O conteúdo binário é convertido para Base64.
3. O motivo da falha é registrado.
4. O documento permanece representado no staging.

Registros sem representação válida provocam falha explícita.

A recuperação de serialização não elimina a necessidade de aprovação das demais regras de qualidade e do Data Contract.

## 10. Qualidade e reconciliação

A política de qualidade utiliza tolerância zero para:

- Divergência entre a contagem esperada e a quantidade extraída.
- Divergência entre extração e staging.
- Identificadores nulos.
- Identificadores duplicados no lote.
- Payloads sem representação válida.
- Violações do Data Contract.
- Divergências impeditivas de reconciliação.

A reconciliação verifica a cobertura das combinações de identificador e hash na Bronze.

Também são registradas contagens acumuladas e identificadores distintos.

As contagens acumuladas complementam a reconciliação do lote, mas não substituem uma comparação integral de todos os identificadores da origem.

O Bronze Job verifica adicionalmente a integridade das tabelas Delta, os metadados e as duplicidades.

## 11. Controle de execução

A tabela `bronze.sample_mflix.control_ingestion_log` registra uma linha de auditoria por coleção processada.

Cada execução possui um UUID utilizado na identificação dos registros materializados.

Os status possuem as seguintes interpretações:

| Status | Significado |
|---|---|
| SUCCESS | Carga e reconciliação concluídas |
| FAILED | Falha sem novas inserções confirmadas |
| PARTIAL | Inserções detectadas ou situação de commit incerta após uma falha |

Cargas FAILED ou PARTIAL não avançam a watermark.

A gravação dos dados e da auditoria ocorre em transações distintas.

## 12. Camada Silver

A transformação Silver utiliza a tabela `bronze.sample_mflix.movies`.

```mermaid
flowchart TD
    A[(Bronze movies)] --> B[ROW_NUMBER por source_id]
    B --> C[Selecionar última versão ingerida]
    C --> D[Interpretar Extended JSON]
    D --> E[Tipagem e achatamento]
    E --> F[(Silver movies)]
    F --> G[EXPLODE cast]
    F --> H[EXPLODE genres]
    G --> I[(movie_cast)]
    H --> J[(movie_genres)]
```

A tabela principal contém uma linha por identificador de filme materializado.

Os campos numéricos são convertidos para tipos analíticos, utilizando TRY_CAST.

Os campos de avaliação do IMDb e Rotten Tomatoes são disponibilizados em colunas achatadas.

Os arrays cast e genres são normalizados separadamente, evitando produtos cartesianos.

Relacionamentos duplicados são eliminados utilizando DISTINCT.

Documentos exclusivamente recuperados em BSON não são interpretados pela transformação Silver atual, permanecendo preservados na Bronze.

### Resultado validado

| Tabela | Registros |
|---|---:|
| movies | 23.539 |
| movie_cast | 90.953 |
| movie_genres | 49.781 |

A tabela principal apresentou 23.539 identificadores únicos e zero duplicidades.

## 13. Orquestração

O Lakeflow Job `mflix_ingestion_pipeline` foi configurado com duas tarefas dependentes.

```mermaid
flowchart TD
    A[Agendamento diário] --> B[ingestao_bronze]
    B -->|Sucesso e ingestion_id| C[validacao_qualidade]
    B -->|Falha| D[Notificação]
    C -->|Falha| D
    C -->|Sucesso| E[Execução concluída]
```

A segunda tarefa recebe o ingestion_id por meio de task values.

O Job utiliza Serverless, retry, agendamento diário, controle de concorrência e notificação de falhas.

A execução demonstrativa concluiu ambas as tarefas com sucesso.

## 14. Observabilidade

O dashboard `Sample Mflix | Pipeline Monitoring` utiliza os registros de auditoria para apresentar indicadores operacionais.

São monitorados volume de ingestão, quantidade de execuções, taxas de sucesso e falha, duração média e volume por coleção.

O notebook observability fornece consultas SQL complementares.

A publicação do dashboard utiliza permissões individuais de acesso aos dados, respeitando as permissões do Unity Catalog.

## 15. Segurança e governança

A conexão com o MongoDB utiliza Databricks Secrets.

Os campos password, jwt e plot_embedding são excluídos pelas projeções configuradas para suas respectivas coleções.

O Data Contract registra nomes dos campos incompatíveis, sem expor seus valores nas mensagens de violação.

O acesso ao staging, à Bronze e à Silver deve respeitar o princípio de menor privilégio.

A política de retenção dos arquivos intermediários deve ser definida conforme as necessidades operacionais e de governança.

## 16. Decisões de arquitetura

| Aspecto | Estratégia |
|---|---|
| Configuração | YAML e JSON externos |
| Extração | PyMongo |
| Staging | Unity Catalog Volume e JSON Lines |
| Bronze | Delta Lake append-only |
| Idempotência | MERGE por identificador e hash |
| Incremental | Watermark persistida |
| Schema drift | Canonical Extended JSON |
| Rescue | BSON em Base64 |
| Data Contract | Validação de documentos e configuração |
| Qualidade | Tolerância zero para divergências impeditivas |
| Silver | Normalização com Spark SQL |
| Orquestração | Lakeflow Jobs |
| Monitoramento | Databricks AI/BI Dashboard |
| Testes | Unittest |
| Credenciais | Databricks Secrets |

## 17. Resultados e limitações

A solução foi validada com as seis coleções do banco sample_mflix.

A última execução integrada registrou:

- Seis coleções com status SUCCESS.
- 26.789 documentos validados pelo Data Contract.
- Zero violações contratuais nos documentos extraídos.
- Zero inserções redundantes.
- 77.114 registros acumulados na Bronze.

A suíte de testes apresentou 22 aprovações.

Os resultados detalhados das execuções, instruções de reprodução, evidências e limitações da solução estão disponíveis no [README principal](../README.md).
