# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Execuções de evidência
# MAGIC 1. Carga full inicial (6 coleções)
# MAGIC 2. Incremental sem novidades (qtd_lida_origem = 0, SUCCESS)
# MAGIC 3. Inserir 1–3 comentários com `date` > watermark e rodar incremental
# MAGIC
# MAGIC Ao final: `SELECT * FROM <catalog>.bronze.control_ingestion_log ORDER BY start_time`

# COMMAND ----------
# TODO
