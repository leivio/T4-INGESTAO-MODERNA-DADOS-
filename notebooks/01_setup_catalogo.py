# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Setup: catálogo, schemas, volumes e tabela de controle
# MAGIC
# MAGIC Todos os nomes vêm do `config/pipeline_config.yaml` (nada fixo aqui).
# MAGIC
# MAGIC | objeto | nome padrão |
# MAGIC |---|---|
# MAGIC | catálogo | `trabalho_mflix` |
# MAGIC | volume da landing | `trabalho_mflix.landing.mflix` |
# MAGIC | volume do dump (modo arquivo) | `trabalho_mflix.landing.dump_sample_mflix` |
# MAGIC | tabelas Bronze | `trabalho_mflix.bronze.<colecao>` |
# MAGIC | controle | `trabalho_mflix.bronze.control_ingestion_log` |
# MAGIC
# MAGIC > Se a sua conta não deixar criar catálogo, troque `catalog: trabalho_mflix` por `catalog: workspace`
# MAGIC > e o `dump_path` para `/Volumes/workspace/landing/dump_sample_mflix` no YAML, e rode de novo.

# COMMAND ----------

# MAGIC %pip install pymongo pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.bronze import BronzeLoader
from mflix_ingestion.config import load_all
from mflix_ingestion.control import ControlLog
from mflix_ingestion.quality import SchemaTracker

cfg, colecoes = load_all(os.path.abspath("../config"))
print(cfg)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {cfg.catalog}")
for schema in (cfg.landing_schema, cfg.bronze_schema, "silver"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.catalog}.{cfg.landing_schema}.{cfg.landing_volume}")

# volume do dump: /Volumes/<catalog>/<schema>/<volume>
_, _, cat_dump, schema_dump, vol_dump = cfg.dump_path.rstrip("/").split("/")[:5]
spark.sql(f"CREATE VOLUME IF NOT EXISTS {cat_dump}.{schema_dump}.{vol_dump}")

ControlLog(spark, cfg.control_table_fqn).create_if_not_exists()
SchemaTracker(spark, cfg).create_if_not_exists()
loader = BronzeLoader(spark, cfg)
for col in colecoes:
    loader.create_table_if_not_exists(col)  # mesmo DDL para todas as coleções

display(spark.sql(f"SHOW VOLUMES IN {cfg.catalog}.{cfg.landing_schema}"))
display(spark.sql(f"SHOW TABLES IN {cfg.catalog}.{cfg.bronze_schema}"))
