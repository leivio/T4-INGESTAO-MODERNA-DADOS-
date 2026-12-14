# Databricks notebook source
# MAGIC %md
# MAGIC # 99 — Resetar o ambiente (voltar ao zero antes de refazer as execuções)
# MAGIC
# MAGIC Apaga **tudo que a pipeline gerou**: tabelas Bronze, tabelas de controle, Silver, arquivos da landing
# MAGIC (incluindo os checkpoints do Auto Loader) e os comentários inseridos pelo notebook 03.
# MAGIC **Não apaga** o dump original (`movies.json`, `comments.json`...).
# MAGIC
# MAGIC ⚠️ Uso só em desenvolvimento: **Run all apaga tudo direto**, sem pedir confirmação.
# MAGIC Depois rode de novo o `01_setup_catalogo`.

# COMMAND ----------

# MAGIC %pip install pymongo pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_all

cfg, colecoes = load_all(os.path.abspath("../config"))

tabelas = [cfg.bronze_table(c) for c in colecoes] + [
    cfg.control_table_fqn,
    f"{cfg.catalog}.{cfg.bronze_schema}.control_schema_history",
] + [f"{cfg.catalog}.silver.{t}" for t in ("movies", "movie_genres", "movie_cast", "comments")]
for t in tabelas:
    spark.sql(f"DROP TABLE IF EXISTS {t}")
    print("tabela removida:", t)

for item in dbutils.fs.ls(cfg.landing_root):  # pastas das coleções + _checkpoints
    dbutils.fs.rm(item.path, recurse=True)
    print("landing removida:", item.path)

for item in dbutils.fs.ls(cfg.dump_path):  # só os inserts simulados da Execução 3
    if "_inseridos_" in item.name:
        dbutils.fs.rm(item.path)
        print("insert simulado removido:", item.path)

print("\nAmbiente zerado. Rode o notebook 01_setup_catalogo antes do Job.")
