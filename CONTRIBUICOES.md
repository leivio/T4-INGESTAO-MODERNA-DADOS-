
# Registro de Contribuições

## Grupo: [Nome do grupo]

| Membro | Matrícula | Contribuições principais |
|---|---|---|
| João Paulo Martins Penha | 2653228 | Desenvolvimento, configuração, ingestão, qualidade, testes, orquestração, camada Silver, Data Contract, observabilidade e documentação técnica. |

## Contribuições individuais

### João Paulo Martins Penha

#### Infraestrutura e configuração

- Configuração do ambiente Databricks Serverless.
- Integração do Databricks com o GitHub.
- Configuração segura da conexão com o MongoDB Atlas.
- Preparação dos catálogos, schemas e volumes no Unity Catalog.
- Definição das configurações externas em YAML e JSON.

#### Engenharia de dados

- Desenvolvimento da pipeline genérica e parametrizada.
- Implementação da extração das seis coleções com PyMongo.
- Implementação do processamento em lotes, projection, retry e connection pooling.
- Implementação das estratégias de carga full e incremental.
- Persistência e gerenciamento da watermark.
- Implementação da camada Bronze em Delta Lake.
- Implementação da idempotência por identificador e hash.
- Implementação dos metadados de rastreabilidade.
- Tratamento de schema drift e rescue BSON.
- Implementação das métricas de qualidade e reconciliação.
- Desenvolvimento do mecanismo de auditoria das execuções.

#### Funcionalidades complementares

- Configuração da orquestração utilizando Lakeflow Jobs.
- Configuração das dependências entre tarefas.
- Configuração de agendamento, retry e notificações.
- Desenvolvimento da camada Silver para a coleção movies.
- Normalização dos relacionamentos entre filmes, atores e gêneros.
- Achatamento e tipagem dos campos analíticos.
- Desenvolvimento e publicação do dashboard de observabilidade.
- Definição dos contratos de dados das seis coleções.
- Integração da validação automática do Data Contract à pipeline.
- Desenvolvimento e execução de 22 testes automatizados.

#### Validação e documentação

- Execução dos três cenários de ingestão previstos na atividade.
- Validação da carga incremental com e sem novos documentos.
- Validação da idempotência e das métricas de qualidade.
- Validação integrada do Data Contract.
- Validação das tabelas Silver.
- Organização das evidências experimentais.
- Desenvolvimento da documentação técnica.
- Elaboração dos diagramas de arquitetura.
- Justificativa da organização dos diretórios e das decisões técnicas.
- Revisão de segurança e preparação do repositório para entrega.

## Detalhamento por commit

### João Paulo Martins Penha

Histórico obtido com:

`git log --oneline --author="João Paulo Martins Penha"`

```text
d52ad6e feat: finalize ingestion pipeline, data contract, silver and observability
d5a0886 refactor: simplify project structure and document ingestion results
```

### Descrição dos commits

| Commit | Contribuições |
|---|---|
| d5a0886 | Refatoração da pipeline, organização modular dos componentes, simplificação da estrutura do projeto, documentação e evidências das execuções obrigatórias. |
| d52ad6e | Finalização da pipeline, Data Contract, camada Silver, testes automatizados, orquestração, observabilidade, validação de qualidade, documentação e evidências complementares. |

