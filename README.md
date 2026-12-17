# Ingestão moderna de dados — Sample Mflix

Pipeline parametrizada do MongoDB Atlas para tabelas Bronze Delta Lake no Databricks. Processa as seis coleções de `sample_mflix` com o mesmo fluxo e mantém o histórico das cargas por coleção.

```mermaid
flowchart LR
    A["MongoDB Atlas<br/>sample_mflix"] --> B["Extração PyMongo"]
    B --> C["Landing<br/>JSONL em Volume"]
    C --> D{"Validação do lote"}
    D -->|Válido| E["Bronze<br/>Delta Lake"]
    D -->|Inválido| Q["Quarentena<br/>Motivo e referência ao arquivo"]
    E --> R["Reconciliação por lote e acumulada"]
    R --> L["Controle de execução"]
    Q --> L
    L -->|Watermark da última carga bem-sucedida| B
```

O [diagrama detalhado](docs/ARQUITETURA.md) descreve o fluxo, as tabelas e as decisões por camada.

## Configuração e execução

| Arquivo | Finalidade |
| --- | --- |
| [config/collections.json](config/collections.json) | Banco, coleção, modo, campo incremental e destino |
| [config/pipeline_config.yaml](config/pipeline_config.yaml) | Volume, tabela de controle e referências ao secret |
| `src/` | Leitura da configuração, extração, validação e reconciliação |
| `notebooks/` | Configuração, execução e inspeção de qualidade no Databricks |
| `jobs/` | Entradas de notebook para ingestão e verificação da Bronze |
| `contracts/`, `resources/` e `dashboards/` | Contrato versionado, definição do job e painel SQL importável |
| `tests/` | Testes com dados sintéticos e mocks |

1. Abra a branch em um Git folder do Databricks com compute Serverless e Unity Catalog. No ambiente de destino, a identidade precisa de acesso de leitura ao Atlas e de permissão para escrever no Volume e nas tabelas configuradas.
2. Cadastre a URI em um secret scope. O notebook `00_setup_secrets` é separado da carga. No workspace existente, a pipeline referencia `trabalho_final/mongodb_uri`.
3. Em um ambiente novo, rode `02_configuracao` para preparar o catálogo e publicar a configuração de coleções no Volume. Em um ambiente existente, compare a configuração do Volume antes de republicá-la.
4. Rode `03_ingestao_bronze` para executar a ingestão e a reconciliação. Use `04_validacao_qualidade` para consultar a comparação das contagens acumuladas separadamente.
5. Para os testes locais, em um ambiente virtual Python, rode `python -m pip install pymongo pyyaml pytest` e `python -m pytest -q`.

Use um ambiente isolado com dados sintéticos para reproduzir falhas e verificar as escritas Delta. As [evidências](docs/evidencias/README.md) distinguem os testes isolados das execuções históricas com o Atlas.

## Decisões técnicas

- **Full e incremental.** `movies`, `users`, `theaters`, `sessions` e `embedded_movies` usam full. `comments` usa incremental pela data BSON `date`. A primeira leitura incremental carrega todos os documentos elegíveis quando a watermark ainda está vazia.
- **Recursos.** O cursor obtém lotes de até 1.000 documentos. A extração serializa linha a linha, inclusive embeddings, sem materializar os documentos completos em memória. Uma instância de `MongoClient` é compartilhada entre as coleções e reutiliza seu pool. Falhas transitórias de rede têm até três tentativas com espera de 1 e 2 segundos e arquivo independente por tentativa. O filtro incremental é aplicado no Atlas. A reconciliação projeta somente `_id`, ainda mantendo essa lista de chaves em memória para construir o DataFrame de comparação.
- **Bronze e idempotência.** O documento é preservado como BSON Extended JSON canônico, com tipos e campos aninhados. O `MERGE` insere somente pares `(_source_id, _record_hash)` inéditos. O hash SHA-256 usa a representação determinística do documento inteiro. O mesmo ID com conteúdo alterado pode manter versões distintas.
- **Rastreabilidade.** Cada linha tem `_ingestion_id`, `_ingestion_timestamp` UTC, `_source_path`, `_load_type` e `_ingestion_date`. A Bronze é particionada pela data de ingestão. O controle associa a execução ao arquivo efetivamente consumido do Landing, às contagens e ao resultado.
- **Schema drift e quarentena.** Campos novos ou tipos de negócio heterogêneos são preservados em `raw_json`. Um lote com envelope inválido, ID inválido ou divergente, documento inválido ou watermark inválida é rejeitado antes do `MERGE`. A tabela `ingestion_quarantine` guarda motivo, quantidade, execução e referência ao arquivo protegido no Landing.
- **Política de qualidade.** O lote aceita zero chaves nulas, zero IDs duplicados, zero registros extraídos ausentes na Bronze e igualdade entre contagens extraída e preparada. Uma reprovação interrompe a execução. A reconciliação acumulada registra IDs só na origem, IDs só na Bronze, versões adicionais e pares repetidos. Uma diferença acumulada pode refletir deleção histórica ou mudança depois do início da extração e é registrada separadamente.

## Limitações e estado da validação

- O incremental usa a fronteira estrita `date > watermark`. Eventos inseridos depois com o mesmo timestamp ou datas mais antigas podem ficar fora da carga normal. A reconciliação evidencia a diferença. Uma recuperação retroativa requer análise e execução controlada.
- As contagens acumuladas são medidas em tabelas distintas, em momentos distintos. A comparação de IDs usa memória proporcional ao número de chaves e funciona para o volume acadêmico.
- O Atlas compartilhado é somente leitura. A Bronze e o Landing podem conter informações sensíveis do conjunto original e exigem acesso restrito. As evidências publicadas mostram somente contagens agregadas.
- A ingestão processou as seis coleções no catálogo principal com `SUCCESS` e persistiu a reconciliação acumulada em todos os casos. O teste isolado em Serverless confirmou a quarentena e a preservação da watermark em falha. A [validação dos bônus](docs/BONUS.md) inclui a execução da Silver e das consultas do dashboard no workspace.

[Rubrica e evidências por requisito](docs/MATRIZ_REQUISITOS.md) · [Evidências de execução](docs/evidencias/README.md) · [Bônus e implantação](docs/BONUS.md) · [Roteiro da apresentação](docs/ROTEIRO_APRESENTACAO.md)
