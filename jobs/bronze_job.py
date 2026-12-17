# Databricks notebook source
# MAGIC %md
# MAGIC # Job 2 — Landing → Bronze (Auto Loader) + controle + qualidade
# MAGIC
# MAGIC Para cada coleção: Auto Loader (`availableNow`) consome somente arquivos novos da landing,
# MAGIC adiciona as colunas de rastreabilidade (R4), faz MERGE *insert-only* por
# MAGIC `(_source_id, _record_hash)` (idempotência) e, para cada manifesto pendente, calcula a
# MAGIC reconciliação (R8) e grava uma linha na `control_ingestion_log` (R5).

# COMMAND ----------

# MAGIC %pip install -q "pymongo>=4.6,<5" pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from mflix_ingestion import runtime
from mflix_ingestion.pipeline import IngestionPipeline

runtime.configure_logging()
runtime.define_widgets(dbutils)

# COMMAND ----------

cfg, collections = runtime.resolve(dbutils)
pipeline = IngestionPipeline(spark, cfg)
records = pipeline.run_bronze(collections)

for r in records:
    print(f"{r.collection:<16} {r.load_type:<12} lidos={r.qtd_lida_origem!s:<7} "
          f"gravados={r.qtd_gravada_destino!s:<7} status={r.status:<8} {r.mensagem_erro or ''}")

# COMMAND ----------

run_ids = sorted({r._ingestion_id for r in records})
if run_ids:
    display(spark.table(cfg.control_table)
            .where(f"_ingestion_id IN ({', '.join(repr(x) for x in run_ids)})")
            .orderBy("collection"))

failed = [r.collection for r in records if r.status == "FAILED"]
if failed and cfg.qualidade.get("falhar_job_em_failed", True):
    raise RuntimeError(f"Bronze/qualidade FAILED para: {failed}. Ver {cfg.control_table}")
