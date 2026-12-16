# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Setup e teste de conexão
# MAGIC Pré-requisito: repositório clonado em *Workspace > Repos* (ou Git folder) e secret criado pelo `00_create_secrets`.

# COMMAND ----------
# MAGIC %pip install pymongo pyyaml
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys

# Caminho da raiz do repo no workspace (ajuste via widget)
dbutils.widgets.text("repo_path", "/Workspace/Repos/<seu_usuario>/T4-INGESTAO-MODERNA-DADOS-")
REPO = dbutils.widgets.get("repo_path")
sys.path.insert(0, REPO)

from src.config import load_pipeline_config, load_collections
from src.extractor import MongoExtractor, format_watermark

cfg = load_pipeline_config(f"{REPO}/config/pipeline_config.yaml")
colecoes = load_collections(f"{REPO}/config/collections.json")

# COMMAND ----------
# URI vem do secret — nunca no código
uri = dbutils.secrets.get(scope=cfg["source"]["secret_scope"], key=cfg["source"]["secret_key_uri"])
ext = MongoExtractor(uri, cfg["resources"])

# COMMAND ----------
# Teste: contagem e maior watermark por coleção
rows = []
for p in colecoes:
    rows.append((p.collection, p.modo_carga, ext.count_source(p, None),
                 format_watermark(ext.max_watermark(p))))
display(spark.createDataFrame(rows, "colecao string, modo string, qtd long, max_watermark string"))

# COMMAND ----------
ext.close()
