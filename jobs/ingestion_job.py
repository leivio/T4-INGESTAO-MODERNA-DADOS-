# Databricks notebook source
# MAGIC %md
# MAGIC # Task 1 — Extração: MongoDB `sample_mflix` → Landing (JSON Lines)
# MAGIC
# MAGIC Fluxo de cada coleção configurada em `config/collections.json`:
# MAGIC 1. busca a última watermark com status SUCCESS/PARTIAL na `control_ingestion_log` (só coleções incrementais);
# MAGIC 2. lê a origem com projection e cursor em lotes (`batch_size`) e grava arquivos `.jsonl` no volume da landing;
# MAGIC 3. registra a execução na tabela de controle com status `EXTRACTED` (ou `FAILED`).
# MAGIC
# MAGIC A carga na Bronze e a reconciliação acontecem na task seguinte (`bronze_job`).
# MAGIC
# MAGIC **Parâmetros (widgets / parâmetros do Job)**
# MAGIC | parâmetro | padrão | uso |
# MAGIC |---|---|---|
# MAGIC | `config_dir` | `../config` | pasta com `pipeline_config.yaml` e `collections.json` |
# MAGIC | `colecoes` | vazio = todas | ex.: `comments` para rodar só uma coleção |
# MAGIC | `modo_origem` | vazio = valor do YAML | `mongodb` ou `arquivo` |
# MAGIC | `job_run_id` | vazio | no Job: `{{job.run_id}}` |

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
dbutils.widgets.text("job_run_id", "")

CONFIG_DIR = os.path.abspath(dbutils.widgets.get("config_dir"))
sys.path.insert(0, os.path.abspath(os.path.join(CONFIG_DIR, "..", "src")))

from mflix_ingestion.config import load_all, parse_lista
from mflix_ingestion.control import ControlLog
from mflix_ingestion.extractor import Extractor
from mflix_ingestion.sources import build_source
from mflix_ingestion.utils import new_ingestion_id, with_retry

cfg, colecoes = load_all(
    CONFIG_DIR,
    somente=parse_lista(dbutils.widgets.get("colecoes")),
    overrides={"modo_origem": dbutils.widgets.get("modo_origem")},
)
job_run_id = dbutils.widgets.get("job_run_id") or None
print(f"origem={cfg.modo_origem} | landing={cfg.landing_root} | controle={cfg.control_table_fqn}")
print("coleções:", [c.collection for c in colecoes])

# COMMAND ----------

# MAGIC %md ### Extração

# COMMAND ----------

control = ControlLog(spark, cfg.control_table_fqn)
control.create_if_not_exists()

ingestion_id = new_ingestion_id()  # um UUID por execução, compartilhado pelas coleções (R4)
print("_ingestion_id desta execução:", ingestion_id)

resultados = []
with build_source(cfg, dbutils) as source:
    extractor = Extractor(source, cfg)

    # Testa a conexão uma vez antes de começar (com retry). Se a origem estiver fora do ar,
    # todas as coleções são registradas como FAILED com a causa, sem esperar timeout coleção por coleção.
    erro_conexao = None
    if hasattr(source, "ping"):
        try:
            with_retry(source.ping, source.retryable_exceptions, cfg.max_retries, cfg.backoff_base_seg)
        except Exception as exc:  # noqa: BLE001
            erro_conexao = (f"MongoDB inacessível ({type(exc).__name__}). Em conta trial sem internet de saída, "
                            f"rode com modo_origem=arquivo. Detalhe: {exc}")
            print(erro_conexao)

    for col in colecoes:
        if erro_conexao:
            r = extractor.failed_result(col, ingestion_id, erro_conexao, job_run_id)
        else:
            wm = control.last_watermark(col.collection) if col.incremental else None
            r = extractor.extract(col, ingestion_id, wm, job_run_id)
        control.register_extraction(r)
        resultados.append(r)

# COMMAND ----------

# MAGIC %md ### Resumo

# COMMAND ----------

display(spark.createDataFrame(
    [(r.collection, r.load_type, r.status, r.qtd_lida_origem, r.qtd_total_origem, len(r.arquivos),
      r.watermark_inicial, r.watermark_final, r.mensagem_erro) for r in resultados],
    "collection string, load_type string, status string, qtd_lida_origem long, qtd_total_origem long, "
    "arquivos int, watermark_inicial string, watermark_final string, mensagem_erro string",
))

falhas = [r.collection for r in resultados if r.status == "FAILED"]
if falhas:
    # A task da Bronze roda mesmo assim (Run if = ALL_DONE) e processa as coleções que deram certo.
    raise RuntimeError(f"Extração falhou para: {falhas} — detalhes em {cfg.control_table_fqn}")
