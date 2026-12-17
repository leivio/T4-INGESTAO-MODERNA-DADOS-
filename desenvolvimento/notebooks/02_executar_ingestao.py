# Databricks notebook source
# MAGIC %md
# MAGIC # Executar ingestão MongoDB para Bronze
# MAGIC
# MAGIC Selecione uma coleção para validar o fluxo ou `todas` para executar a carga
# MAGIC configurada. A URI é lida do Databricks Secret Scope.
# MAGIC
# MAGIC **Execução manual:** a célula de dependências prepara o ambiente. A próxima
# MAGIC célula reinicia o Python somente se os pacotes ainda não estiverem disponíveis.
# MAGIC Se houver reinício, execute novamente a partir de `Preparar execução`.
# MAGIC O Job de execução instala as dependências pelo ambiente Serverless do projeto.

# COMMAND ----------

# MAGIC %pip install pymongo PyYAML databricks-sdk

# COMMAND ----------

try:
    import bson
    import yaml
    from databricks.sdk import WorkspaceClient  # noqa: F401
except ModuleNotFoundError:
    dbutils.library.restartPython()
else:
    print("Dependências disponíveis; não é necessário reiniciar o Python.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preparar execução

# COMMAND ----------

from pathlib import Path
import sys

from pyspark.sql import functions as F

try:
    dbutils.widgets.get("colecao")
except Exception:
    dbutils.widgets.dropdown(
        "colecao",
        "todas",
        [
            "comments",
            "movies",
            "users",
            "theaters",
            "sessions",
            "embedded_movies",
            "todas",
        ],
        "Coleção",
    )

local_notebook = Path(
    dbutils.notebook.entry_point.getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

# O caminho retornado pelo contexto pode ser lógico (por exemplo, /Repos/...).
# Os arquivos de uma Git Folder são acessados pelo caminho físico /Workspace/...
candidatos_notebook = [
    local_notebook,
    Path("/Workspace") / str(local_notebook).lstrip("/"),
]
diretorio_projeto = None
for candidato in candidatos_notebook:
    raiz = candidato.parent.parent
    if (raiz / "src" / "ingestao").is_dir() and (raiz / "config").is_dir():
        diretorio_projeto = raiz
        break

if diretorio_projeto is None:
    raise FileNotFoundError(
        "Não encontrei src/ingestao e config ao lado deste notebook. "
        "Abra 02_executar_ingestao.py pela Git Folder associada, dentro de "
        "desenvolvimento/notebooks, e confirme que a pasta desenvolvimento "
        "contém src e config."
    )

sys.path.insert(0, str(diretorio_projeto / "src"))

from ingestao import carregar_configuracoes, executar_ingestao

configuracao = carregar_configuracoes(diretorio_projeto / "config")
uri_mongodb = dbutils.secrets.get(
    scope=configuracao.segredos.escopo,
    key=configuracao.segredos.chave_uri_mongodb,
)

identificador_execucao, resultados = executar_ingestao(
    spark=spark,
    configuracao=configuracao,
    uri_mongodb=uri_mongodb,
    colecao_especifica=dbutils.widgets.get("colecao"),
)

print(f"Execução: {identificador_execucao}")
display(spark.table(configuracao.controle.tabela).where(
    F.col("_ingestion_id") == identificador_execucao
))

if any(resultado.status == "FAILED" for resultado in resultados):
    raise RuntimeError(
        "Uma ou mais coleções falharam. Consulte a tabela de controle exibida acima."
    )
