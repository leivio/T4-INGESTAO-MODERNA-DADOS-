# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Exploração da origem (embasa as decisões de engenharia)
# MAGIC
# MAGIC Tudo é calculado **no MongoDB** via `count_documents`/`aggregate` (pushdown):
# MAGIC só resultados agregados (poucas linhas) chegam ao driver — nada de `list(cursor)`
# MAGIC sobre coleções grandes.

# COMMAND ----------

# MAGIC %pip install -q "pymongo>=4.6,<5" pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_config
from mflix_ingestion.extractor import MongoExtractor

cfg = load_config("../config/pipeline_config.yaml", "../config/collections.json")
uri = dbutils.secrets.get(cfg.origem["secret_scope"], cfg.origem["secret_key"])
ex = MongoExtractor(uri, cfg.origem.get("conexao"), cfg.origem.get("retry"))
db = ex._client[cfg.origem["database"]]
print("MongoDB", ex.server_info(), "| coleções:", ex.list_collections(cfg.origem["database"]))

# COMMAND ----------

# MAGIC %md ## Volumes por coleção (validação do R8 / Execução 1)

# COMMAND ----------

rows = []
for cc in cfg.collections:
    try:
        stats = db.command("collStats", cc.collection)
    except Exception:  # collStats pode estar indisponível conforme versão/permissão
        stats = {}
    rows.append((cc.collection, cc.modo_carga, ex.count(cc.database, cc.collection),
                 int(stats.get("avgObjSize", 0)), round(stats.get("size", 0) / 1024 / 1024, 2)))
display(spark.createDataFrame(rows, "collection string, modo_carga string, docs long, "
                                    "avg_doc_bytes long, tamanho_mb double"))

# COMMAND ----------

# MAGIC %md ## Ranges das watermarks e consistência dos tipos

# COMMAND ----------

def watermark_profile(collection: str, campo: str) -> dict:
    pipeline = [
        {"$group": {
            "_id": {"$type": f"${campo}"},
            "qtd": {"$sum": 1},
            "min": {"$min": f"${campo}"},
            "max": {"$max": f"${campo}"},
        }}
    ]
    return list(db[collection].aggregate(pipeline))  # 1 linha por tipo BSON (pequeno)

for cc in cfg.collections:
    if cc.campo_watermark:
        print(cc.collection, cc.campo_watermark)
        for r in watermark_profile(cc.collection, cc.campo_watermark):
            print("   ", r)

# COMMAND ----------

# lastupdated (string) segue sempre o padrão 'YYYY-MM-DD HH:MM:SS.fffffffff'? Se sim, a
# comparação lexicográfica equivale à cronológica e a watermark string é segura.
regex = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$"
fora_padrao = db.movies.count_documents({"lastupdated": {"$exists": True, "$not": {"$regex": regex}}})
sem_campo = db.movies.count_documents({"lastupdated": {"$exists": False}})
print(f"movies.lastupdated fora do padrão: {fora_padrao} | ausente: {sem_campo}")

# COMMAND ----------

# MAGIC %md ## Schema drift: tipos divergentes no mesmo campo (típico NoSQL)

# COMMAND ----------

def type_drift(collection: str, campos: list[str]) -> list[tuple]:
    out = []
    for campo in campos:
        for r in db[collection].aggregate([
            {"$group": {"_id": {"$type": f"${campo}"}, "qtd": {"$sum": 1}}}
        ]):
            out.append((collection, campo, r["_id"], r["qtd"]))
    return out

drift = (type_drift("movies", ["year", "runtime", "imdb.rating", "imdb.votes", "released",
                               "tomatoes", "awards.wins", "rated"])
         + type_drift("theaters", ["location.geo.coordinates"]))
display(spark.createDataFrame(drift, "collection string, campo string, tipo_bson string, qtd long"))

# COMMAND ----------

# MAGIC %md ## Campos largos / sensíveis (justificam as projections)

# COMMAND ----------

emb = db.embedded_movies.find_one({"plot_embedding": {"$exists": True}}, {"plot_embedding": 1})
if emb:
    n = len(emb["plot_embedding"])
    print(f"plot_embedding: {n} floats ≈ {n * 8 / 1024:.1f} KB/doc (excluído na projection)")
print("users com password:", db.users.count_documents({"password": {"$exists": True}}))
print("sessions:", db.sessions.count_documents({}), "| com jwt:",
      db.sessions.count_documents({"jwt": {"$exists": True}}))

# COMMAND ----------

ex.close()
