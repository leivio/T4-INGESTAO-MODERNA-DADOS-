# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Inserir comentários de teste (Execução 3)
# MAGIC
# MAGIC Insere 1–3 documentos em `comments` com `date` = agora (após a watermark atual),
# MAGIC referenciando um filme existente. Depois rode o `03_executar_pipeline` com
# MAGIC `collection = comments`: `qtd_lida_origem` deve ser exatamente a quantidade inserida.
# MAGIC
# MAGIC Requer usuário com permissão de escrita no MongoDB.

# COMMAND ----------

# MAGIC %pip install -q "pymongo>=4.6,<5" pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import datetime as dt
import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from pymongo import MongoClient

from mflix_ingestion.config import load_config

dbutils.widgets.dropdown("quantidade", "3", ["1", "2", "3"], "Quantidade")
cfg = load_config("../config/pipeline_config.yaml", "../config/collections.json")
uri = dbutils.secrets.get(cfg.origem["secret_scope"], cfg.origem["secret_key"])

# COMMAND ----------

qtd = int(dbutils.widgets.get("quantidade"))
with MongoClient(uri, tz_aware=True, appname="mflix-ingestion-teste") as client:
    db = client[cfg.origem["database"]]
    filme = db.movies.find_one({}, {"_id": 1, "title": 1})
    wm_atual = db.comments.find_one({}, {"date": 1}, sort=[("date", -1)])["date"]
    agora = dt.datetime.now(dt.timezone.utc)
    docs = [{
        "name": "Teste Ingestao",
        "email": "teste.ingestao@example.com",
        "movie_id": filme["_id"],
        "text": f"Comentário de teste {i + 1} para validar a carga incremental",
        "date": agora + dt.timedelta(milliseconds=i),
    } for i in range(qtd)]
    res = db.comments.insert_many(docs)

print(f"maior date antes: {wm_atual} | inseridos {len(res.inserted_ids)} em '{filme['title']}'")
print("ids:", [str(i) for i in res.inserted_ids])
