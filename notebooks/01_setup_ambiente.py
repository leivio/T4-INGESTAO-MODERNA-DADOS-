# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Setup do ambiente (Unity Catalog)
# MAGIC
# MAGIC Cria (se não existirem) schemas, volumes e a tabela de controle, usando os nomes
# MAGIC de `config/pipeline_config.yaml`. As tabelas Bronze são criadas pela própria
# MAGIC pipeline na primeira carga (schema inferido pelo Auto Loader).
# MAGIC
# MAGIC | Objeto | Nome |
# MAGIC |---|---|
# MAGIC | Landing (volume) | `<catalog>.landing.mflix` |
# MAGIC | Estado Auto Loader (volume) | `<catalog>.bronze.pipeline_state` |
# MAGIC | Bronze | `<catalog>.bronze.mflix_<collection>` |
# MAGIC | Controle | `<catalog>.bronze.control_ingestion_log` |

# COMMAND ----------

# MAGIC %pip install -q pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_config
from mflix_ingestion.control import ControlLog

cfg = load_config("../config/pipeline_config.yaml", "../config/collections.json")
d = cfg.destino
print("catalog:", d["catalog"])

# COMMAND ----------

# No Databricks Free Edition normalmente já existe um catálogo do workspace; o CREATE
# CATALOG pode exigir permissão de metastore admin - por isso o try.
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {d['catalog']}")
except Exception as e:
    print("CREATE CATALOG ignorado:", str(e)[:200])

statements = [
    f"CREATE SCHEMA IF NOT EXISTS {d['catalog']}.{d['schema_landing']} COMMENT 'Arquivos brutos extraídos das origens'",
    f"CREATE SCHEMA IF NOT EXISTS {d['catalog']}.{d['schema_bronze']} COMMENT 'Camada Bronze - append-only, fiel à origem'",
    f"CREATE VOLUME IF NOT EXISTS {d['catalog']}.{d['schema_landing']}.{d['volume_landing']} COMMENT 'Landing sample_mflix (JSONL)'",
    f"CREATE VOLUME IF NOT EXISTS {d['catalog']}.{d['schema_bronze']}.{d['volume_estado']} COMMENT 'Checkpoints e schemas do Auto Loader'",
]
for s in statements:
    print(s)
    spark.sql(s)

ControlLog(spark, cfg.control_table).ensure_table()
print("OK:", cfg.control_table)

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE {cfg.control_table}"))
