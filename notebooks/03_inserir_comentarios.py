# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Inserir comentários novos (preparação da Execução 3)
# MAGIC
# MAGIC Insere de 1 a 3 documentos em `comments` com `date` = agora (UTC), portanto **depois** da watermark atual.
# MAGIC
# MAGIC - modo `mongodb`: `insert_many` direto no MongoDB (usa o secret, nada de URI no código);
# MAGIC - modo `arquivo`: grava um arquivo `comments_inseridos_<timestamp>.json` no volume do dump,
# MAGIC   que o `FileSource` lê junto com o restante — o efeito para a pipeline é o mesmo de um insert.
# MAGIC
# MAGIC Depois rode o Job (ou `jobs/ingestion_job` + `jobs/bronze_job`) com `colecoes = comments`.

# COMMAND ----------

# MAGIC %pip install pymongo pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import datetime as dt
import os
import sys

from bson import ObjectId

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_all
from mflix_ingestion.control import ControlLog
from mflix_ingestion.sources import build_source

dbutils.widgets.dropdown("quantidade", "3", ["1", "2", "3"])
dbutils.widgets.text("modo_origem", "")

cfg, _ = load_all(os.path.abspath("../config"), overrides={"modo_origem": dbutils.widgets.get("modo_origem")})
print("watermark atual de comments:", ControlLog(spark, cfg.control_table_fqn).last_watermark("comments"))

# COMMAND ----------

# Um filme que existe na coleção, para o comentário ficar coerente com o modelo (movie_id -> movies._id)
MOVIE_ID = ObjectId("573a1390f29313caabcd4135")  # "Blacksmith Scene" (1893)
agora = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)  # naive UTC, como o pymongo devolve

novos = [
    {
        "_id": ObjectId(),
        "name": "Weyne Gabriel",
        "email": "weyne.teste@example.com",
        "movie_id": MOVIE_ID,
        "text": f"Comentário de teste {i + 1} da Execução 3 do trabalho final (ingestão incremental).",
        "date": agora + dt.timedelta(milliseconds=i),
    }
    for i in range(int(dbutils.widgets.get("quantidade")))
]

with build_source(cfg, dbutils) as fonte:
    inseridos = fonte.insert("comments", novos)

print(f"{inseridos} comentário(s) inserido(s) na origem ({cfg.modo_origem}):")
for d in novos:
    print(f"  _id={d['_id']}  date={d['date'].isoformat()}")
