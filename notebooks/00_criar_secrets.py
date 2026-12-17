# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Criação do Secret Scope (executar UMA vez, separado do projeto)
# MAGIC
# MAGIC A URI do MongoDB **nunca** é versionada. Este notebook recebe a URI por widget
# MAGIC (o valor do widget não é salvo no arquivo `.py` do repositório) e a grava no
# MAGIC Databricks Secret Scope. A pipeline lê com `dbutils.secrets.get(...)`.
# MAGIC
# MAGIC **Alternativa recomendada (CLI):**
# MAGIC ```bash
# MAGIC databricks secrets create-scope conn-db
# MAGIC databricks secrets put-secret conn-db cnn-mongodb-sampleflix   # cola a URI no prompt
# MAGIC ```
# MAGIC
# MAGIC ⚠️ Depois de executar: **apague o valor do widget** e **não** salve outputs deste notebook.

# COMMAND ----------

dbutils.widgets.text("scope", "conn-db", "Secret scope")
dbutils.widgets.text("key", "cnn-mongodb-sampleflix", "Secret key")
dbutils.widgets.text("mongo_uri", "", "MongoDB URI (NÃO versionar)")

# COMMAND ----------

import requests

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
instance = ctx.apiUrl().get()
headers = {"Authorization": f"Bearer {ctx.apiToken().get()}"}

scope = dbutils.widgets.get("scope")
key = dbutils.widgets.get("key")
uri = dbutils.widgets.get("mongo_uri")
assert uri.startswith(("mongodb://", "mongodb+srv://")), "Informe a URI do MongoDB no widget"

# 1) cria o scope (ignora se já existir)
r = requests.post(f"{instance}/api/2.0/secrets/scopes/create", headers=headers,
                  json={"scope": scope, "initial_manage_principal": "users"}, timeout=30)
if r.status_code == 200:
    print(f"Scope '{scope}' criado.")
elif "RESOURCE_ALREADY_EXISTS" in r.text:
    print(f"Scope '{scope}' já existe.")
else:
    raise RuntimeError(f"Erro ao criar scope ({r.status_code}): {r.text}")

# 2) grava/atualiza o segredo
r = requests.post(f"{instance}/api/2.0/secrets/put", headers=headers,
                  json={"scope": scope, "key": key, "string_value": uri}, timeout=30)
r.raise_for_status()
print(f"Secret '{scope}/{key}' gravado.")
del uri

# COMMAND ----------

# Limpa o widget com a credencial
dbutils.widgets.remove("mongo_uri")

# Validação sem expor o valor
print("Secret legível:", len(dbutils.secrets.get(scope, key)) > 0,
      "| chaves no scope:", [s.key for s in dbutils.secrets.list(scope)])
