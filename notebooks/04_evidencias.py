# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Evidências das execuções
# MAGIC
# MAGIC Consultas usadas para os prints de `docs/evidencias/` e para o corpo do Pull Request.

# COMMAND ----------

# MAGIC %pip install pymongo pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_all

cfg, colecoes = load_all(os.path.abspath("../config"))
CTRL = cfg.control_table_fqn
spark.sql(f"USE CATALOG {cfg.catalog}")
print(CTRL)

# COMMAND ----------

# MAGIC %md ## 1. Execuções registradas (uma linha por coleção por execução)

# COMMAND ----------

display(spark.sql(f"""
    SELECT DENSE_RANK() OVER (ORDER BY exec_inicio) AS execucao, *
    FROM (
        SELECT MIN(start_time) OVER (PARTITION BY _ingestion_id) AS exec_inicio,
               _ingestion_id, collection, load_type, status, watermark_campo, watermark_inicial, watermark_final,
               qtd_lida_origem, qtd_landing, qtd_gravada_destino, qtd_duplicados_ignorados,
               qtd_total_origem, qtd_acumulada_destino, divergencia_acumulada_pct,
               qtd_source_id_nulo, qtd_duplicados_lote, start_time, end_time, duracao_seg, mensagem_erro
        FROM {CTRL}
    )
    ORDER BY exec_inicio, collection
"""))

# COMMAND ----------

# MAGIC %md ## 2. Watermark atual de cada coleção incremental

# COMMAND ----------

display(spark.sql(f"""
    SELECT collection, watermark_campo, MAX(watermark_final) AS watermark_atual
    FROM {CTRL}
    WHERE load_type IS NOT NULL AND watermark_campo IS NOT NULL AND status IN ('SUCCESS', 'PARTIAL')
    GROUP BY collection, watermark_campo
"""))

# COMMAND ----------

# MAGIC %md ## 3. Bronze: total de linhas x `_source_id` distintos (sem duplicação) e quarentena

# COMMAND ----------

consultas = [
    f"""SELECT '{c.collection}' AS colecao, COUNT(*) AS linhas, COUNT(DISTINCT _source_id) AS source_id_distintos,
               COUNT(*) - COUNT(DISTINCT coalesce(_source_id, ''), _record_hash) AS duplicatas_exatas,
               COUNT(_quarantine_reason) AS em_quarentena,
               COUNT(DISTINCT _ingestion_id) AS execucoes_que_gravaram
        FROM {cfg.bronze_table(c)}"""
    for c in colecoes
]
display(spark.sql(" UNION ALL ".join(consultas)))

# COMMAND ----------

# MAGIC %md ## 4. Colunas de rastreabilidade (R4) e partição

# COMMAND ----------

display(spark.sql(f"DESCRIBE TABLE {cfg.bronze_table(colecoes[0])}"))

# COMMAND ----------

# MAGIC %md ## 5. Campos sensíveis fora da Bronze (projection na origem)

# COMMAND ----------

por_nome = {c.collection: c for c in colecoes}
verificacoes = [("users", "password"), ("sessions", "jwt"), ("embedded_movies", "plot_embedding")]
display(spark.sql(" UNION ALL ".join(
    f"""SELECT '{col}' AS colecao, '{campo}' AS campo,
               COUNT_IF(get_json_object(payload, '$.{campo}') IS NOT NULL) AS docs_com_o_campo
        FROM {cfg.bronze_table(por_nome[col])}"""
    for col, campo in verificacoes if col in por_nome
)))

# COMMAND ----------

# MAGIC %md ## 6. Execução 3 — comentários novos na Bronze

# COMMAND ----------

display(spark.sql(f"""
    SELECT _source_id, get_json_object(payload, '$.name') AS name, get_json_object(payload, '$.date') AS date,
           get_json_object(payload, '$.text') AS text, _ingestion_id, _load_type, _ingestion_timestamp, _source_file
    FROM {cfg.bronze_table(por_nome['comments'])}
    WHERE _load_type = 'incremental'
    ORDER BY _ingestion_timestamp DESC
"""))

# COMMAND ----------

# MAGIC %md ## 7. Schema drift registrado

# COMMAND ----------

display(spark.sql(f"""
    SELECT collection, _ingestion_id, registrado_em, qtd_campos, campos_novos, campos_ausentes
    FROM {cfg.catalog}.{cfg.bronze_schema}.control_schema_history
    ORDER BY registrado_em
"""))

# COMMAND ----------

# MAGIC %md ## 8. Texto pronto para o corpo do Pull Request (Markdown)

# COMMAND ----------

colunas = ["execucao", "collection", "load_type", "status", "watermark_inicial", "watermark_final",
           "qtd_lida_origem", "qtd_gravada_destino", "qtd_acumulada_destino", "qtd_total_origem", "duracao_seg"]
linhas = spark.sql(f"""
    SELECT DENSE_RANK() OVER (ORDER BY exec_inicio) AS execucao, *
    FROM (SELECT MIN(start_time) OVER (PARTITION BY _ingestion_id) AS exec_inicio, * FROM {CTRL})
    ORDER BY exec_inicio, collection
""").select(*colunas).collect()

def fmt(v):
    return "" if v is None else (f"{v:.1f}" if isinstance(v, float) else str(v))

md = ["| " + " | ".join(colunas) + " |", "|" + "---|" * len(colunas)]
md += ["| " + " | ".join(fmt(r[c]) for c in colunas) + " |" for r in linhas]
print("\n".join(md))
