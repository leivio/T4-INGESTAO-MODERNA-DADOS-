# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Criar o secret com a conexão do MongoDB (rodar UMA vez)
# MAGIC
# MAGIC Separado do projeto de propósito: a connection string **nunca** fica no código nem no Git.
# MAGIC Mesmo método da aula (`code-samples/create-secret.py`): API REST de secrets usando o token da própria sessão.
# MAGIC
# MAGIC 1. Cole a connection string no widget **mongo_uri** (lá em cima do notebook).
# MAGIC 2. Rode as células.
# MAGIC 3. **Apague o valor do widget** depois — o widget não vai para o Git, mas não deixe ele preenchido.
# MAGIC
# MAGIC > Só é necessário para `origem.modo: mongodb`. No modo `arquivo` (trial sem internet) pode pular.

# COMMAND ----------

import requests

dbutils.widgets.text("secret_scope", "conn-db")
dbutils.widgets.text("secret_key", "cnn-mongodb-sampleflix")
dbutils.widgets.text("mongo_uri", "")  # preencher na interface; NUNCA escrever aqui no código

SCOPE = dbutils.widgets.get("secret_scope")
KEY = dbutils.widgets.get("secret_key")

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
API = ctx.apiUrl().get()
HEADERS = {"Authorization": f"Bearer {ctx.apiToken().get()}"}

# COMMAND ----------

# Cria o scope (se já existir, a API responde RESOURCE_ALREADY_EXISTS e seguimos)
r = requests.post(f"{API}/api/2.0/secrets/scopes/create", headers=HEADERS,
                  json={"scope": SCOPE, "initial_manage_principal": "users"})
print(r.status_code, "scope criado" if r.ok else r.json().get("error_code"))

# COMMAND ----------

valor = dbutils.widgets.get("mongo_uri").strip()
if not valor:
    raise ValueError("Preencha o widget mongo_uri antes de rodar esta célula.")

r = requests.post(f"{API}/api/2.0/secrets/put", headers=HEADERS,
                  json={"scope": SCOPE, "key": KEY, "string_value": valor})
print("Secret gravado!" if r.ok else f"Erro ({r.status_code}): {r.text}")

# COMMAND ----------

# Conferência: o Databricks mostra [REDACTED] no lugar do valor
print([k.key for k in dbutils.secrets.list(SCOPE)])
print(dbutils.secrets.get(SCOPE, KEY))
