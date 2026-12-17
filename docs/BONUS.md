# Bônus do trabalho

Os cinco itens abaixo somam 17 pontos na rubrica e estão sujeitos ao teto de 15. As verificações foram realizadas no Databricks Free Edition em 17/12/2026. O job foi criado com agenda pausada e o painel foi salvo como rascunho nativo no workspace.

| Item | Entrega | Evidência verificada |
| --- | --- | --- |
| Silver de filmes (+4) | `src/silver.py` e notebook `05_silver_movies` | Execução bem-sucedida sobre a Bronze real e contagens conferidas por SQL |
| Orquestração (+4) | Bundle `databricks.yml` e `resources/ingestion.job.yml` | Job criado com três tarefas, dependências, retry, agenda pausada e notificação conferidos pela API |
| Observabilidade (+3) | `dashboards/Observabilidade-Mflix.lvdash.json` e três consultas SQL versionadas | Dashboard criado com seis painéis. As três consultas rodaram no warehouse com dados reais do controle |
| Testes (+3) | `tests/`, incluindo normalização, hash, watermark e contrato | 20 testes locais e uma execução Spark/Delta isolada bem-sucedida |
| Data contract (+3) | `contracts/bronze.json`, `src/contracts.py` e notebook `03` | Validação das seis configurações no notebook isolado e teste local de rejeição de versão e campo de watermark divergentes |

## Evidências verificadas no workspace

| Medição | Resultado |
| --- | ---: |
| IDs distintos de filmes na Bronze | 23.539 |
| Filmes na Silver | 23.539 |
| IDs da Bronze ausentes na Silver | 0 |
| Linhas em `movie_cast` | 90.953 |
| Linhas em `movie_genres` | 49.781 |
| Teste isolado após duas publicações | 2 filmes, 2 versões, 2 linhas de elenco e 2 de gêneros |

O job do trabalho apareceu em Lakeflow Jobs com sequência Bronze → validação → Silver, agenda diária às 08h pausada, concorrência máxima de 1, dois retries de ingestão e notificação de falha. A Bronze principal já tinha sido validada pelos notebooks operacionais. A Silver foi executada separadamente, com leitura da Bronze e criação de objetos novos no schema Silver. O job agendado ficou pausado.

Na verificação do painel, o log tinha 16 execuções por coleção, com 103.910 documentos lidos, 77.121 gravados, duração média de 10,24 s e taxa de falha de 0%. As contagens são agregadas do histórico do log e incluem leituras de reprocessamento.

## Executar a verificação isolada

No Git folder atualizado, selecione compute Serverless e execute `notebooks/06_validacao_bonus`. O notebook usa dados sintéticos e cria um schema exclusivo `mflix.validacao_bonus_...`. Ele grava a própria Bronze de teste, publica a Silver duas vezes, compara o SHA-256 com o valor calculado em Python e executa as consultas do dashboard sobre um log sintético. O resultado esperado é `PASSOU`. O notebook conserva as tabelas de evidência no schema de teste.

## Publicar a Silver de filmes

O notebook `05_silver_movies` lê apenas a Bronze. A publicação padrão tem como destino `mflix.silver`; os parâmetros `source_bronze` e `silver_schema` permitem validar outro destino. Use o notebook isolado para testes.

| Objeto | Grão |
| --- | --- |
| `movies_versions` | Um par `(_source_id, _record_hash)`. O `MERGE` só insere versões inéditas |
| `movies` | Um filme por `_source_id`. A versão é escolhida pela data da ingestão e, em empate, pelo hash |
| `movie_cast` | Um membro de elenco por filme e nome |
| `movie_genres` | Um gênero por filme e gênero |

Campos `imdb` e `tomatoes` são achatados. Números BSON e strings numéricas válidas são convertidos para inteiro ou número de precisão dupla, conforme o campo. Campos ausentes ficam nulos e arrays ausentes ficam vazios. Valores incompatíveis são registrados em `quality_issues`; o JSON canônico permanece na Bronze. A fonte de normalização é a versão mais recente **registrada na Bronze**, de acordo com a data de ingestão Delta.

## Criar e validar o job

O bundle usa a conexão autenticada da Databricks CLI. Informe o e-mail de notificação com a variável `failure_email`.

```powershell
databricks bundle validate -t dev --profile trabalho-final --var "failure_email=SEU_EMAIL"
databricks bundle deploy -t dev --profile trabalho-final --var "failure_email=SEU_EMAIL"
```

O deploy cria a configuração do job com o agendamento diário pausado. A sequência é Bronze → verificação da Bronze → Silver. O job limita a concorrência a uma execução e a ingestão tem até dois retries adicionais com intervalo de 60 s. Cada tarefa tem timeout, e a falha do job notifica o e-mail configurado. A configuração e o secret do ambiente precisam estar disponíveis antes da primeira execução. O notebook de secrets fica fora do job.

Alternativamente, no workspace, crie um Lakeflow Job Serverless com as mesmas tarefas, dependências e configurações do YAML, apontando para os notebooks no Git folder atualizado. Mantenha a agenda pausada. O job principal grava na Bronze e na Silver, por isso a validação sintética é feita separadamente pelo notebook `06`.

## Importar o dashboard

No Databricks, abra **Dashboards → Import dashboard from file**, selecione `dashboards/Observabilidade-Mflix.lvdash.json` e escolha um warehouse SQL do workspace. O painel consulta `mflix.control.control_ingestion_log` usando a identidade do usuário conectado. Ele mostra volume diário, documentos lidos e gravados, duração média, taxa de falha e última execução e métricas de qualidade por coleção. A taxa usa execuções com status `FAILED` sobre todas as linhas do controle. A coluna de lotes medidos sinaliza históricos anteriores à persistência das métricas.

[Job e tarefas](https://docs.databricks.com/aws/en/dev-tools/bundles/job-task-types) · [Importação de dashboard](https://docs.databricks.com/aws/en/dashboards/automate/import-export)
