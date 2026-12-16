# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Criação de secrets (separado do projeto, conforme enunciado)
# MAGIC A URI do Atlas é informada por widget na hora da execução. **Nunca** versionar o valor
# MAGIC (nem limpar o widget sem apagar o valor do histórico do notebook).

# COMMAND ----------
import requests

SCOPE = "conn-db"
KEY = "cnn-mongodb-sampleflix"

dbutils.widgets.text("mongo_uri", "")
uri = dbutils.widgets.get("mongo_uri")
assert uri, "Informe a URI no widget mongo_uri"

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
instance, token = ctx.apiUrl().get(), ctx.apiToken().get()
headers = {"Authorization": f"Bearer {token}"}

# COMMAND ----------
r = requests.post(f"{instance}/api/2.0/secrets/scopes/create", headers=headers,
                  json={"scope": SCOPE, "initial_manage_principal": "users"})
print(r.status_code, r.text)  # 400 RESOURCE_ALREADY_EXISTS é aceitável

# COMMAND ----------
r = requests.post(f"{instance}/api/2.0/secrets/put", headers=headers,
                  json={"scope": SCOPE, "key": KEY, "string_value": uri})
print("OK" if r.status_code == 200 else f"Erro {r.status_code}: {r.text}")

# COMMAND ----------
dbutils.widgets.remove("mongo_uri")
