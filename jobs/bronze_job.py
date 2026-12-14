# Databricks notebook source
# MAGIC %md
# MAGIC # Task 2 — Landing → Bronze (Auto Loader + Delta) e reconciliação
# MAGIC
# MAGIC 1. Lista as execuções com status `EXTRACTED` na `control_ingestion_log`.
# MAGIC 2. Para cada coleção com pendência, roda o **Auto Loader** (`cloudFiles`, `trigger(availableNow=True)`):
# MAGIC    o checkpoint garante que cada arquivo da landing é lido uma única vez, e o MERGE só-insert
# MAGIC    (`_source_id` + `_record_hash`) garante que reprocessar não duplica nada na Bronze.
# MAGIC 3. Reconcilia origem × landing × Bronze e fecha a linha de controle como `SUCCESS`, `PARTIAL` ou `FAILED`.

# COMMAND ----------

# MAGIC %pip install pymongo pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

dbutils.widgets.text("config_dir", "../config")
dbutils.widgets.text("colecoes", "")
dbutils.widgets.text("modo_origem", "")

CONFIG_DIR = os.path.abspath(dbutils.widgets.get("config_dir"))
sys.path.insert(0, os.path.abspath(os.path.join(CONFIG_DIR, "..", "src")))

from mflix_ingestion.bronze import BronzeLoader
from mflix_ingestion.config import load_all, parse_lista
from mflix_ingestion.control import ControlLog
from mflix_ingestion.quality import Reconciler, SchemaTracker

cfg, colecoes = load_all(
    CONFIG_DIR,
    somente=parse_lista(dbutils.widgets.get("colecoes")),
    overrides={"modo_origem": dbutils.widgets.get("modo_origem")},
)
por_nome = {c.collection: c for c in colecoes}

control = ControlLog(spark, cfg.control_table_fqn)
control.create_if_not_exists()
pendentes = control.pending(por_nome)
print(f"{len(pendentes)} extração(ões) aguardando a Bronze:",
      [(p["collection"], p["_ingestion_id"][:8]) for p in pendentes])

# COMMAND ----------

# MAGIC %md ### Auto Loader por coleção

# COMMAND ----------

loader = BronzeLoader(spark, cfg)
erros_carga = {}
for nome in sorted({p["collection"] for p in pendentes}):
    try:
        loader.run(por_nome[nome])
    except Exception as exc:  # noqa: BLE001 - registra no controle e segue para a próxima coleção
        erros_carga[nome] = f"Falha na carga Bronze: {type(exc).__name__}: {exc}"[:2000]
        print(f"[{nome}] {erros_carga[nome]}")

# COMMAND ----------

# MAGIC %md ### Reconciliação e status final (R8)

# COMMAND ----------

reconciler = Reconciler(spark, cfg)
for p in pendentes:
    nome = p["collection"]
    if nome in erros_carga:
        control.finalize(p["_ingestion_id"], nome, "FAILED", {}, erros_carga[nome])
        continue
    res = reconciler.reconciliar(por_nome[nome], p)
    control.finalize(p["_ingestion_id"], nome, res.status, res.metricas, res.mensagem)
    print(f"[{nome}] {res.status} {res.metricas} {res.mensagem or ''}")

# COMMAND ----------

# MAGIC %md ### Schema drift (R7) — schema inferido de cada lote fica em `control_schema_history`

# COMMAND ----------

tracker = SchemaTracker(spark, cfg)
tracker.create_if_not_exists()
for p in pendentes:
    nome = p["collection"]
    if nome in erros_carga:
        continue
    try:
        drift = tracker.registrar(por_nome[nome], p["_ingestion_id"])
        if drift and (drift[0] or drift[1]):
            print(f"[{nome}] SCHEMA DRIFT -> campos novos: {drift[0]} | campos ausentes: {drift[1]}")
    except Exception as exc:  # noqa: BLE001 - observabilidade não pode derrubar a carga
        print(f"[{nome}] aviso: não foi possível registrar o schema ({type(exc).__name__}: {exc})")

# COMMAND ----------

ids = [p["_ingestion_id"] for p in pendentes]
if ids:
    display(spark.table(cfg.control_table_fqn)
            .where(f"_ingestion_id IN ({', '.join(repr(i) for i in set(ids))})")
            .select("collection", "load_type", "status", "watermark_inicial", "watermark_final",
                    "qtd_lida_origem", "qtd_landing", "qtd_gravada_destino", "qtd_duplicados_ignorados",
                    "qtd_acumulada_destino", "qtd_total_origem", "divergencia_acumulada_pct",
                    "duracao_seg", "mensagem_erro")
            .orderBy("collection"))

falhas = spark.table(cfg.control_table_fqn).where(
    f"status = 'FAILED' AND _ingestion_id IN ({', '.join(repr(i) for i in set(ids)) or 'NULL'})").count()
if falhas:
    raise RuntimeError(f"{falhas} coleção(ões) terminaram FAILED — veja {cfg.control_table_fqn}")
