# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "pymongo",
#   "pyyaml",
# ]
# ///
# MAGIC %pip install pymongo pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text(
    "project_root",
    ""
)

dbutils.widgets.text("config_file", "collections.json")
dbutils.widgets.text("collection", "all")

root = dbutils.widgets.get("project_root").strip()
config_file = dbutils.widgets.get("config_file")
collection = dbutils.widgets.get("collection")

assert root.startswith("/Workspace/"), \
    "Informe o caminho absoluto do projeto."

assert Path(root).exists(), \
    "Pasta do projeto não encontrada."

assert (Path(root) / "src" / "pipeline.py").exists(), \
    "Arquivo pipeline.py não encontrado."

if root not in sys.path:
    sys.path.insert(0, root)

from src.pipeline import run_pipeline
from src.configuration import read_config

cfg = read_config(root, config_file, collection)

print("Configurações carregadas com sucesso!")
print("Caminho:", root)
print("Banco:", cfg["database"])
print("Função disponível:", callable(run_pipeline))
print("Coleção selecionada:", collection)

print("\nColeções que serão processadas:")

for spec in cfg["collections"]:
    print("-", spec["collection"])

# COMMAND ----------

run_id = run_pipeline(spark, dbutils, cfg)

dbutils.jobs.taskValues.set(
    key="ingestion_id",
    value=run_id
)

# COMMAND ----------

from pyspark.sql import functions as F

display(
    spark.table(cfg["control_table"])
    .filter(F.col("_ingestion_id") == run_id)
    .select(
        "collection",
        "load_type",
        "qtd_lida_origem",
        "qtd_gravada_destino",
        "qtd_ja_existente",
        "qtd_destino_acumulada",
        "pct_nulos_source_id",
        "qtd_ids_duplicados_lote",
        "status"
    )
    .orderBy("collection")
)