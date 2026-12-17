# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Execução interativa da pipeline (extract → bronze → controle)
# MAGIC
# MAGIC Mesmo código dos jobs (`jobs/ingestion_job.py` + `jobs/bronze_job.py`), em um só
# MAGIC notebook, para gerar as evidências:
# MAGIC
# MAGIC | Execução | Como rodar |
# MAGIC |---|---|
# MAGIC | 1 — carga inicial (todas as coleções) | `collection = all` |
# MAGIC | 2 — incremental sem novidades | `collection = comments` (rodar logo em seguida) |
# MAGIC | 3 — incremental com dados novos | rodar `04_inserir_dados_teste` e depois `collection = comments` |
# MAGIC
# MAGIC Prova de idempotência: rodar a Execução 1 de novo → `qtd_gravada_destino = 0`.

# COMMAND ----------

# Instala as dependências apenas se faltarem e SEM reiniciar o Python: no Serverless,
# reiniciar o Python numa sessão que já rodou streams quebra o listener de streaming
# ("Failed to reconnect streaming listener"). Assim, pode-se dar "Run all" várias vezes.
import importlib.util
import subprocess
import sys

_deps = {"pymongo": "pymongo>=4.6,<5", "yaml": "pyyaml"}
_faltando = [pkg for mod, pkg in _deps.items() if importlib.util.find_spec(mod) is None]
if _faltando:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", *_faltando])
    importlib.invalidate_caches()
print("dependências OK", "(instaladas agora: %s)" % _faltando if _faltando else "")

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from mflix_ingestion import runtime
from mflix_ingestion.pipeline import IngestionPipeline
from mflix_ingestion.utils import new_run_id

runtime.configure_logging()
runtime.define_widgets(dbutils)
dbutils.widgets.dropdown("etapa", "all", ["all", "extract", "bronze"], "07. etapa")

# COMMAND ----------

cfg, collections = runtime.resolve(dbutils)
pipeline = IngestionPipeline(spark, cfg)
etapa = dbutils.widgets.get("etapa")
run_id = new_run_id()
print(f"run_id={run_id} | etapa={etapa} | coleções={[c.collection for c in collections]}")

if etapa in ("all", "extract"):
    for r in pipeline.run_extract(collections, runtime.mongo_uri(dbutils, cfg), run_id=run_id):
        print(f"[extract] {r['collection']:<16} {r['status']:<10} lidos={r.get('qtd_lida_origem', '-')}")

if etapa in ("all", "bronze"):
    records = pipeline.run_bronze(collections)

# COMMAND ----------

# MAGIC %md ## Resultado desta execução na `control_ingestion_log`

# COMMAND ----------

display(spark.sql(f"""
    SELECT _ingestion_id, collection, load_type, watermark_inicial, watermark_final,
           qtd_lida_origem, qtd_gravada_destino, qtd_ignorada_idempotencia, qtd_ausente_destino,
           qtd_duplicada_lote, pct_nulos_source_id, qtd_total_origem, qtd_total_destino,
           divergencia_lote_pct, divergencia_acumulada_pct,
           start_time, end_time, duracao_seg, status, mensagem_erro
    FROM {cfg.control_table}
    WHERE _ingestion_id = '{run_id}'
    ORDER BY collection
"""))
