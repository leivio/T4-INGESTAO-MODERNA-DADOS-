# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Conferir o dump (somente modo `arquivo`)
# MAGIC
# MAGIC A conta trial do Databricks não tem saída para a internet, então o MongoDB não é alcançável
# MAGIC (`Network is unreachable`). Para rodar a mesma pipeline, as coleções exportadas do MongoDB
# MAGIC (Extended JSON, formato do `mongoexport`) ficam num volume e o `FileSource` as lê como se fosse o banco.
# MAGIC
# MAGIC **Antes de rodar:** Catalog → `trabalho_mflix` → `landing` → volume `dump_sample_mflix` → *Upload to this volume*:
# MAGIC `movies.json`, `comments.json`, `users.json`, `theaters.json`, `sessions.json` e
# MAGIC `sample_mflix.embedded_movies.json` (pode manter esse nome).

# COMMAND ----------

# MAGIC %pip install pymongo pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_all
from mflix_ingestion.sources import FileSource, SourceNotAvailable

cfg, colecoes = load_all(os.path.abspath("../config"))
display(dbutils.fs.ls(cfg.dump_path))

# COMMAND ----------

# Volumes documentados em docs/SAMPLE_MFLIX.md
ESPERADO = {"movies": "~21.000", "comments": "~50.000", "users": "~185", "theaters": "~1.500",
            "sessions": "~1-10", "embedded_movies": "~3.500"}

fonte = FileSource(cfg.dump_path)
linhas = []
for col in colecoes:
    try:
        qtd, status = fonte.count(col.collection), "OK"
    except SourceNotAvailable as exc:
        qtd, status = None, f"FALTANDO: {exc}"
    linhas.append((col.collection, col.modo_carga, qtd, ESPERADO.get(col.collection), status))

display(spark.createDataFrame(linhas, "collection string, modo_carga string, documentos long, "
                                      "volume_documentado string, status string"))
