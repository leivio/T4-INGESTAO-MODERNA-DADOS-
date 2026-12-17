# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Evidências e observabilidade
# MAGIC
# MAGIC Consultas para: (a) as 3 execuções obrigatórias, (b) prova de idempotência,
# MAGIC (c) conferência das colunas de rastreabilidade (R4), (d) métricas para dashboard
# MAGIC (volume por dia, duração, taxa de falha). Salve prints em `docs/evidencias/`.

# COMMAND ----------

# MAGIC %pip install -q pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_config

cfg = load_config("../config/pipeline_config.yaml", "../config/collections.json")
LOG = cfg.control_table
print(LOG)

# COMMAND ----------

# MAGIC %md ## (a) Histórico de execuções — evidência das execuções 1, 2 e 3

# COMMAND ----------

display(spark.sql(f"""
    SELECT _ingestion_id, collection, load_type, watermark_inicial, watermark_final,
           qtd_lida_origem, qtd_gravada_destino, qtd_ignorada_idempotencia,
           qtd_total_origem, qtd_total_destino, start_time, duracao_seg, status, mensagem_erro
    FROM {LOG}
    ORDER BY start_time DESC, collection
"""))

# COMMAND ----------

# Somente a coleção incremental: inicial -> sem novidades -> com dados novos
display(spark.sql(f"""
    SELECT start_time, _ingestion_id, load_type, watermark_inicial, watermark_final,
           qtd_lida_origem, qtd_gravada_destino, qtd_total_origem, qtd_total_destino, status
    FROM {LOG} WHERE collection = 'comments' ORDER BY start_time
"""))

# COMMAND ----------

# MAGIC %md ## (b) Idempotência: nenhuma Bronze pode ter (_source_id, _record_hash) duplicado

# COMMAND ----------

checks = []
for cc in cfg.collections:
    if not spark.catalog.tableExists(cc.destino):
        checks.append((cc.collection, cc.destino, None, None, None, "tabela inexistente (coleção vazia?)"))
        continue
    r = spark.sql(f"""
        SELECT count(*) AS linhas,
               count(DISTINCT _source_id) AS ids_distintos,
               count(*) - count(DISTINCT _source_id, _record_hash) AS duplicatas_exatas
        FROM {cc.destino}
    """).first()
    checks.append((cc.collection, cc.destino, r["linhas"], r["ids_distintos"], r["duplicatas_exatas"],
                   "OK" if r["duplicatas_exatas"] == 0 else "DUPLICADO"))
display(spark.createDataFrame(checks, "collection string, tabela string, linhas long, "
                                      "ids_distintos long, duplicatas_exatas long, resultado string"))

# COMMAND ----------

# MAGIC %md ## (c) Colunas de rastreabilidade (R4) e registros em quarentena (R7)

# COMMAND ----------

required = {"_ingestion_id", "_ingestion_timestamp", "_source_path", "_load_type", "_ingestion_date", "_source_id"}
for cc in cfg.collections:
    if spark.catalog.tableExists(cc.destino):
        df = spark.table(cc.destino)
        faltando = required - set(df.columns)
        rescued = df.where("_rescued_data IS NOT NULL").count() if "_rescued_data" in df.columns else 0
        print(f"{cc.destino:<45} R4 faltando={sorted(faltando) or 'nenhuma'} | _rescued_data não nulo={rescued}")

# COMMAND ----------

display(spark.sql(f"""
    SELECT _ingestion_date, _ingestion_id, _load_type, _source_path, count(*) AS linhas
    FROM {next(c.destino for c in cfg.collections if c.collection == "comments")}
    GROUP BY ALL ORDER BY _ingestion_date, _ingestion_id
"""))

# COMMAND ----------

# MAGIC %md ## (d) Observabilidade — base para o dashboard (AI/BI Dashboard ou SQL)

# COMMAND ----------

# Volume por dia e coleção
display(spark.sql(f"""
    SELECT _ingestion_date AS dia, collection,
           sum(qtd_lida_origem) AS lidos, sum(qtd_gravada_destino) AS gravados
    FROM {LOG} GROUP BY ALL ORDER BY dia, collection
"""))

# COMMAND ----------

# Duração média/máxima e taxa de falha por coleção
display(spark.sql(f"""
    SELECT collection,
           count(*) AS execucoes,
           round(avg(duracao_seg), 1) AS duracao_media_seg,
           max(duracao_seg) AS duracao_max_seg,
           round(100 * avg(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END), 1) AS taxa_falha_pct,
           round(100 * avg(CASE WHEN status = 'PARTIAL' THEN 1 ELSE 0 END), 1) AS taxa_partial_pct
    FROM {LOG} GROUP BY collection ORDER BY collection
"""))

# COMMAND ----------

# Última execução de cada coleção (visão "semáforo")
display(spark.sql(f"""
    SELECT * EXCEPT (rn) FROM (
      SELECT collection, status, load_type, end_time, qtd_lida_origem, qtd_gravada_destino,
             watermark_final, mensagem_erro,
             row_number() OVER (PARTITION BY collection ORDER BY end_time DESC) AS rn
      FROM {LOG})
    WHERE rn = 1 ORDER BY collection
"""))
