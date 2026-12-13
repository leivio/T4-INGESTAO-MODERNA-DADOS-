# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "pymongo",
# ]
# ///
print([s.name for s in dbutils.secrets.listScopes()])
print([s.key for s in dbutils.secrets.list("conn-db")])

# COMMAND ----------

assert dbutils.secrets.get(scope="conn-db", key="cnn-mongodb-sampleflix")
print("Secret da Aula 05 acessível")

# COMMAND ----------

# MAGIC %pip install pymongo

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pymongo import MongoClient

uri = dbutils.secrets.get(
    scope="conn-db",
    key="cnn-mongodb-sampleflix"
)

with MongoClient(
    uri,
    serverSelectionTimeoutMS=15000
) as client:

    client.admin.command("ping")

    print("Conexão estabelecida com sucesso!")

# COMMAND ----------

colecoes = [
    "movies",
    "comments",
    "users",
    "theaters",
    "sessions",
    "embedded_movies"
]

with MongoClient(uri) as client:

    db = client["sample_mflix"]
    existentes = db.list_collection_names()

    resultados = [
        (
            colecao,
            colecao in existentes,
            db[colecao].count_documents({})
        )
        for colecao in colecoes
    ]

display(
    spark.createDataFrame(
        resultados,
        ["collection", "existe", "documentos"]
    )
)