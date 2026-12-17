# Pipeline de Ingestão Moderna — `sample_mflix`

## Introdução

Este projeto foi desenvolvido como trabalho final da disciplina de Ingestão
Moderna de Dados da pós-graduação. Seu objetivo é demonstrar a ingestão do banco
MongoDB disponibilizado para a disciplina na camada Bronze de um lakehouse no
Databricks, usando Delta Lake.

A solução processa seis coleções do banco de exemplo `sample_mflix`. Os documentos
são extraídos em lotes, preservados em formato bruto e acompanhados por metadados
de ingestão. O fluxo também registra cada execução e encaminha documentos que não
puderem ser serializados para uma tabela de quarentena.

Este README explica, passo a passo, como preparar e executar o projeto no
Databricks, mesmo para quem ainda não conhece a plataforma.

## Fontes

- **Dados de origem:** banco `sample_mflix` disponibilizado pelo professor. A
  documentação do conjunto de dados descreve as coleções utilizadas no projeto:
  [MongoDB — Sample Mflix Dataset Collections](https://www.mongodb.com/docs/manual/sample-data/sample-mflix/).
- **Plataforma:** instruções oficiais de [inscrição na Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition)
  e suas [limitações](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
- **Armazenamento:** documentação oficial para [criar e gerenciar Volumes do Unity Catalog](https://docs.databricks.com/aws/en/volumes/utility-commands).
- **Referência acadêmica:** repositório da disciplina consultado somente para
  leitura, como referência de estrutura e checklist de entrega:
  [T4 — Ingestão Moderna de Dados](https://github.com/leivio/T4-INGESTAO-MODERNA-DADOS-).
- **Código do projeto:** repositório GitHub utilizado para versionar esta
  implementação:
  [T4-INGESTAO-MODERNA-DADOS- — aamartins86](https://github.com/aamartins86/T4-INGESTAO-MODERNA-DADOS-).

## Como aplicar o projeto

Do zero à primeira carga: siga esta sequência. A Free Edition cria o workspace
na inscrição. O projeto disponibiliza dois Jobs: **Implantação**, que prepara
Unity Catalog e valida a configuração, e **Execução**, que carrega as coleções.

1. **Criar o Databricks:** [abrir inscrição gratuita](https://login.databricks.com/signup).
   Depois de confirmar a conta, o workspace abre automaticamente.
2. **Usar o MongoDB do professor:** não crie conta, cluster ou banco MongoDB.
   O projeto conecta ao banco `sample_mflix` disponibilizado para a disciplina.
   A URI está no campo `string_value` do exemplo
   [`code-samples/create-secret.py`](code-samples/create-secret.py); o leitor
   [`code-samples/mongo_reader.py`](code-samples/mongo_reader.py) seleciona o
   banco `sample_mflix`. Não execute `create-secret.py` no Databricks: ele grava
   uma credencial escrita diretamente no código. Copie a URI apenas para o
   campo protegido do passo 4, sem colocá-la em outro arquivo.
3. **Adicionar o projeto ao Databricks:** abra **Workspace > Git folders > Add
   Git folder**, informe
   `https://github.com/aamartins86/T4-INGESTAO-MODERNA-DADOS-.git`, escolha a
   branch `main` e abra a pasta `desenvolvimento`.
4. **Configurar o segredo uma vez:** abra
   [`01_configurar_segredos.py`](desenvolvimento/notebooks/01_configurar_segredos.py)
   pela Git Folder e execute manualmente. Se necessário, adicione `databricks-sdk`
   no painel **Environment**. Cole a URI do professor somente no campo protegido;
   nunca em parâmetros de Job, arquivos ou no GitHub. O notebook não solicita a
   URI novamente se o segredo já existir.
5. **Instalar a Databricks CLI no Windows:** em um terminal, execute:

   ```powershell
   winget install Databricks.DatabricksCLI
   ```

   Feche e reabra o terminal. Consulte a
   [instalação oficial da CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)
   se não tiver `winget`.
6. **Autenticar a CLI:** copie o endereço do workspace da barra do navegador e
   execute, substituindo o exemplo pelo seu endereço:

   ```powershell
   databricks auth login --host "https://SEU-WORKSPACE.cloud.databricks.com" --profile t4-estudo
   ```

7. **Validar e publicar os Jobs:** clone o repositório no computador, abra o
   terminal e execute os comandos abaixo. Se já tiver um clone local, pule o
   primeiro comando e entre na pasta `desenvolvimento` do clone. A CLI usa o
   perfil `t4-estudo` criado no passo anterior:

   ```powershell
   git clone https://github.com/aamartins86/T4-INGESTAO-MODERNA-DADOS-.git
   cd .\T4-INGESTAO-MODERNA-DADOS-\desenvolvimento
   databricks bundle validate -t dev --profile t4-estudo
   databricks bundle deploy -t dev --profile t4-estudo
   ```

   O Bundle publica os Jobs definidos em `jobs/`. Como o destino é de
   desenvolvimento, o Databricks pode prefixar o nome exibido com `dev` e seu
   usuário. Veja a
   [referência oficial de Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/).
8. **Executar a implantação:** no Databricks, abra **Workflows > Jobs**, escolha
   **Ingestão moderna - Implantação** e clique em **Run now**. Esse Job executa
   `00_preparar_ambiente.py` e depois valida o segredo com o notebook 01. A URI
   deve estar cadastrada pelo passo 4; Jobs não podem pedir a URI
   interativamente.
9. **Executar a carga:** em **Workflows > Jobs**, escolha
   **Ingestão moderna - Execução** e clique em **Run now**. Ele executa o notebook
   02 com `colecao=todas`, instalando as dependências no ambiente Serverless do
   Job. A carga salva JSONL no Volume Landing e tabelas Delta na Bronze. O Job
   fica sem agendamento automático; configure um horário somente se desejar
   automatizar as cargas futuras.

   Na execução manual do notebook 02, as dependências são instaladas pela célula
   `%pip`. O módulo `bson` vem junto com `pymongo`; não instale outro pacote
   `bson`.

> **Nunca coloque a URI no código ou no GitHub.**

## Tabelas, tipo de carga e armazenamento

Cada coleção é gravada em uma tabela Delta na Bronze e também em arquivos JSONL
brutos no Volume Landing. O caminho dos arquivos inclui a coleção e o período da
execução (`AAAA/AAAA-MM/AAAA-MM-DD`):

| Coleção de origem | Tabela Delta Bronze | Tipo de carga | Diretório no Volume Landing |
|---|---|---|---|
| `movies` | `meucatalogo.bronze.movies` | Incremental por `lastupdated` | `/Volumes/meucatalogo/landing/files/sample_mflix/movies/` |
| `comments` | `meucatalogo.bronze.comments` | Incremental por `date` | `/Volumes/meucatalogo/landing/files/sample_mflix/comments/` |
| `users` | `meucatalogo.bronze.users` | Completa | `/Volumes/meucatalogo/landing/files/sample_mflix/users/` |
| `theaters` | `meucatalogo.bronze.theaters` | Completa | `/Volumes/meucatalogo/landing/files/sample_mflix/theaters/` |
| `sessions` | `meucatalogo.bronze.sessions` | Completa | `/Volumes/meucatalogo/landing/files/sample_mflix/sessions/` |
| `embedded_movies` | `meucatalogo.bronze.embedded_movies` | Completa | `/Volumes/meucatalogo/landing/files/sample_mflix/embedded_movies/` |

As cargas incrementais usam o watermark da última execução bem-sucedida. Se
ainda não houver histórico da coleção no Volume Landing, a primeira execução
faz a leitura completa para garantir que os arquivos brutos também sejam
formados. Os arquivos são particionados por ano, mês e dia, e cada lote gera um
arquivo JSONL. Além das seis tabelas de dados, o pipeline mantém
`meucatalogo.bronze.control_ingestion_log` para controle das execuções e
`meucatalogo.quarantine.invalid_documents` para documentos inválidos.

<details>
<summary>Detalhes, resultados esperados e solução de problemas</summary>

### Preparação do workspace

A inscrição na Free Edition cria o workspace, compute Serverless e storage
padrão; não é necessário configurar AWS, Azure, Google Cloud ou criar um cluster
clássico. A edição tem limites de uso e é voltada a projetos de estudo. Consulte
as [limitações oficiais](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

O notebook 00 cria o catálogo `meucatalogo`, os schemas `bronze`, `quarantine` e
`landing`, e o Volume `files`. A execução do notebook 02 grava arquivos JSONL
brutos por lote no Volume `meucatalogo.landing.files`, organizados em pastas
diárias. As tabelas Delta ficam em `meucatalogo.bronze.<coleção>`. Se a criação
do catálogo falhar por permissão, a conta precisa receber o privilégio Unity
Catalog para criar catálogos.

### MongoDB e URI

A origem é o MongoDB já disponibilizado para a disciplina; o projeto não cria
outro banco. O notebook 01 procura o segredo no Secret Scope `conn-db`, chave
`cnn-mongodb-sampleflix`, os mesmos nomes usados no exemplo do professor. Se o
segredo já estiver cadastrado, o notebook não pede a URI. Caso ainda não exista,
solicita a URI uma única vez e a salva nesse local. A conexão com o Mongo só é
verificada quando o notebook 02 inicia a ingestão. O exemplo do professor
`code-samples/create-secret.py` contém uma credencial diretamente no código;
por isso, não o execute nem copie essa credencial para arquivos versionados.

**Limitação de rede:** a Free Edition restringe o acesso de saída à internet a
domínios confiáveis; pode bloquear a conexão ao servidor MongoDB fornecido pelo
professor. Se a conexão falhar por rede, será necessário usar um ambiente com
conectividade autorizada pelo responsável pela origem.

### Como conferir o resultado

- `SUCCESS`: carga concluída; confira as tabelas de cada coleção em
  `meucatalogo.bronze` e o log `meucatalogo.bronze.control_ingestion_log`.
- Arquivos brutos: confira o Volume `meucatalogo.landing.files`, na pasta
  `sample_mflix/<coleção>/<ano>/<ano-mês>/<ano-mês-dia>/`.
- `PARTIAL` ou `FAILED`: leia `mensagem_erro` no log antes de tentar novamente.
- Documentos inválidos: consulte `meucatalogo.quarantine.invalid_documents`.
- Se `from ingestao import ...` falhar, clique em **Switch to associated Git
  folder** e abra o notebook em `desenvolvimento/notebooks` dentro da Git Folder.
  O pacote `desenvolvimento/src/ingestao` e a pasta `desenvolvimento/config`
  precisam estar no repositório.

Para evidências da entrega, salve capturas sem credenciais em
`desenvolvimento/docs/evidencias/`. Se uma URI for exposta, avise o responsável
pelo banco para revogar ou trocar a credencial e atualize o segredo no Databricks.

</details>

## Arquitetura

```mermaid
flowchart LR
    A[(MongoDB do professor<br/>sample_mflix)] -->|cursor paginado<br/>full ou incremental| B[Pipeline PySpark]
    S[Databricks Secret Scope] -. URI protegida .-> B
    C[Configuração<br/>JSON + YAML] --> B
    B -->|JSONL bruto por período| V[(Volume Landing)]
    B -->|documento bruto + metadados| D[(Delta Bronze)]
    B --> E[(control_ingestion_log)]
    B --> F[(quarentena)]
    J[Job de implantação] -->|00 ambiente + 01 validação| B
    K[Job de execução] -->|02 todas as coleções| B
    E --> G[Reconciliação e<br/>observabilidade]
```

Detalhes das decisões técnicas: [`desenvolvimento/docs/ARQUITETURA.md`](desenvolvimento/docs/ARQUITETURA.md).

### Estrutura do projeto

```text
repositorio/
├── README.md
├── code-samples/
└── desenvolvimento/
    ├── config/                 # parâmetros globais e por coleção
    ├── docs/                   # arquitetura, decisões e evidências
    ├── jobs/                   # pontos de entrada dos Jobs Databricks
    ├── notebooks/              # configuração de segredos e execução
    ├── src/ingestao/           # extração, carga, controle e qualidade
    ├── tests/                  # testes automatizados
    ├── CONTRIBUICOES.md
    └── pyproject.toml
```

### Decisões do projeto

- **Plataforma:** Databricks, PySpark e Delta Lake.
- **Fidelidade Bronze:** cada documento é preservado integralmente em
  `_raw_document`, usando MongoDB Extended JSON; campos técnicos ficam em colunas
  separadas.
- **Incremental:** `comments.date` e `movies.lastupdated`; as demais coleções
  começam como carga completa.
- **Idempotência:** escrita Delta somente para `_source_id` ainda não existente;
  a Bronze não atualiza nem exclui registros já materializados.
- **Variação de schema:** o conteúdo bruto não depende de schema inferido.
  Documento inválido é enviado à quarentena com o motivo, nunca descartado em
  silêncio.
- **Segurança:** a URI do MongoDB é obtida de um Databricks Secret Scope, e não é
  armazenada no código.

## Validação no Databricks

O núcleo de configuração, extração, carga Bronze, controle, watermark e
quarentena está implementado. O fluxo ainda precisa ser executado no workspace
do grupo para validar permissões, conectividade com o MongoDB do professor,
formato de notebook e compatibilidade com a versão do Databricks Runtime. As
evidências dessa execução devem ser salvas em
`desenvolvimento/docs/evidencias/`.

