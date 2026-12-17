# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — Reset do ambiente (DESTRUTIVO)
# MAGIC
# MAGIC Apaga tabelas Bronze, tabela de controle, landing e checkpoints/schemas do Auto Loader
# MAGIC para refazer as evidências do zero. Exige digitar `CONFIRMO` no widget.

# COMMAND ----------

# MAGIC %pip install -q pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import shutil
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_config

dbutils.widgets.text("confirmacao", "", "Digite CONFIRMO para apagar")
cfg = load_config("../config/pipeline_config.yaml", "../config/collections.json")

# COMMAND ----------

assert dbutils.widgets.get("confirmacao") == "CONFIRMO", "Reset não confirmado"

for cc in cfg.collections:
    spark.sql(f"DROP TABLE IF EXISTS {cc.destino}")
    print("drop", cc.destino)
spark.sql(f"DROP TABLE IF EXISTS {cfg.control_table}")
print("drop", cfg.control_table)

for path in (cfg.landing_root, cfg.state_root):
    for name in os.listdir(path) if os.path.isdir(path) else []:
        shutil.rmtree(os.path.join(path, name), ignore_errors=True)
    print("limpo", path)

dbutils.widgets.remove("confirmacao")
