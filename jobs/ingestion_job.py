# Databricks notebook source
# MAGIC %md
# MAGIC # Job 1 — Extração MongoDB → Landing
# MAGIC
# MAGIC Lê as coleções configuradas em `config/collections.json` (ou a informada no widget),
# MAGIC aplicando watermark persistida (incremental), projection, leitura paginada e retry,
# MAGIC e grava JSONL em lotes na landing + 1 manifesto por coleção.
# MAGIC
# MAGIC Próxima etapa: `jobs/bronze_job.py`.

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
from mflix_ingestion.utils import new_run_id

runtime.configure_logging()
runtime.define_widgets(dbutils)
dbutils.widgets.text("run_id", "", "07. run_id (opcional)")

# COMMAND ----------

cfg, collections = runtime.resolve(dbutils)
run_id = dbutils.widgets.get("run_id") or new_run_id()
print(f"run_id={run_id}")
print("coleções:", [(c.collection, c.modo_carga, c.campo_watermark) for c in collections])

pipeline = IngestionPipeline(spark, cfg)
results = pipeline.run_extract(collections, runtime.mongo_uri(dbutils, cfg), run_id=run_id)

for r in results:
    print(f"{r['collection']:<16} {r['status']:<10} lidos={r.get('qtd_lida_origem', '-'):<7} "
          f"load_type={r.get('load_type', '-'):<12} wm_final={r.get('watermark_final')}")

# COMMAND ----------

# Repassa o run_id para a task seguinte do Workflow (rastreabilidade)
try:
    dbutils.jobs.taskValues.set(key="run_id", value=run_id)
except Exception:  # execução interativa, fora de um Job
    pass

failed = [r["collection"] for r in results if r["status"] == "FAILED"]
if failed and cfg.qualidade.get("falhar_job_em_failed", True):
    raise RuntimeError(f"Extração falhou para: {failed}. Ver {cfg.control_table}")
