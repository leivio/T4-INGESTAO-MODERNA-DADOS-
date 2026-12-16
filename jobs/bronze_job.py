# Databricks notebook source
"""Job 2 — Landing -> Bronze (reprocessamento/replay a partir dos arquivos da landing).

Lê os arquivos `.jsonl` já depositados na landing (`<landing>/<collection>/*.jsonl`) e os grava na
Bronze Delta com o mesmo `BronzeWriter` do job de ingestão: colunas R4, `_raw_json` (R7),
quarentena, MERGE idempotente por (_source_id, _row_hash) (R3/R6), reconciliação (R8) e uma linha
no control_ingestion_log por coleção (R5).

Por ser idempotente, rodá-lo de novo sobre arquivos já carregados não insere nada; serve para
recarregar a Bronze (ex.: tabela recriada, falha na etapa Bronze do job 1) sem tocar na origem.
Não altera a watermark: o log registra `watermark_final = NULL`, e `get_last_watermark` ignora
linhas sem watermark.

Execução:
  Databricks: widgets repo_path e collection (vazio = todas).
  Local:      python jobs/bronze_job.py [--collection comments] [--workdir .local_lake]
"""
import datetime
import glob
import os
import sys
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) if "__file__" in globals() else ""


def landing_files(landing_root: str, collection: str) -> list:
    """Arquivos da coleção, em ordem cronológica (o nome carrega o timestamp)."""
    return sorted(glob.glob(os.path.join(landing_root, collection, f"{collection}_*.jsonl")))


def count_lines(path: str) -> int:
    with open(path, encoding="utf-8") as f:
        return sum(1 for line in f if line.strip())


def reprocess(bronze, control, cfg: dict, colecoes: list, landing_root: str,
              ingestion_id: str = None) -> list:
    """Landing -> Bronze para cada coleção; devolve a lista de RunLog gravados."""
    from src.control import RunLog
    from src.quality import Metrics, evaluate

    ingestion_id = ingestion_id or str(uuid.uuid4())
    logs = []
    for params in colecoes:
        start = datetime.datetime.now(datetime.timezone.utc)
        log = RunLog(ingestion_id, params.collection, params.modo_carga, start_time=start)
        try:
            files = landing_files(landing_root, params.collection)
            m = Metrics(qtd_origem=0, qtd_landing=0)
            for path in files:                       # arquivo a arquivo: memória limitada
                n = count_lines(path)
                r = bronze.load(path, params, ingestion_id)
                m.qtd_origem += n
                m.qtd_landing += n
                m.inseridos += r["inseridos"]
                m.ignorados += r["ignorados"]
                m.quarentena += r["quarentena"]
                m.duplicados_lote += r["duplicados_lote"]
            log.qtd_lida_origem = m.qtd_landing      # "origem" aqui = landing
            log.qtd_gravada_destino = m.inseridos
            log.qtd_ignorada_duplicada = m.ignorados + m.duplicados_lote
            log.qtd_quarentena = m.quarentena
            q = evaluate(m, cfg)
            log.status = q.status
            msg = f"reprocessamento landing->bronze ({len(files)} arquivo(s))"
            log.mensagem_erro = f"{msg}; {q.mensagem}" if q.mensagem else msg
        except Exception as e:  # noqa: BLE001 — registra a falha e segue para a próxima coleção
            log.status = "FAILED"
            log.mensagem_erro = f"{type(e).__name__}: {e}"[:1000]
        finally:
            end = datetime.datetime.now(datetime.timezone.utc)
            log.end_time, log.duracao_seg = end, (end - start).total_seconds()
            control.write_run_log(log)
        logs.append(log)
    return logs


def main_databricks(spark, repo_path: str, only_collection: str = ""):
    sys.path.insert(0, repo_path)
    from src.config import load_collections, load_pipeline_config
    from src.control import DeltaControl
    from src.loader import BronzeWriter

    cfg = load_pipeline_config(f"{repo_path}/config/pipeline_config.yaml")
    colecoes = load_collections(f"{repo_path}/config/collections.json")
    if only_collection:
        colecoes = [c for c in colecoes if c.collection == only_collection]
    t = cfg["target"]
    landing = f"/Volumes/{t['catalog']}/{t['landing_schema']}/{t['landing_volume']}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {t['catalog']}.{t['bronze_schema']}")
    control = DeltaControl(spark, cfg)
    control.ensure_table()
    return reprocess(BronzeWriter(spark, cfg), control, cfg, colecoes, landing)


def main_local(workdir: str, only_collection: str = ""):
    sys.path.insert(0, ROOT)
    from src.config import load_collections, load_pipeline_config
    from src.local_backend import LocalBronzeWriter, LocalControl

    cfg = load_pipeline_config(os.path.join(ROOT, "config", "pipeline_config.yaml"))
    colecoes = load_collections(os.path.join(ROOT, "config", "collections.json"))
    if only_collection:
        colecoes = [c for c in colecoes if c.collection == only_collection]
    lake = os.path.join(workdir, "lake")
    control = LocalControl(lake, cfg)
    control.ensure_table()
    return reprocess(LocalBronzeWriter(lake, cfg), control, cfg, colecoes,
                     os.path.join(workdir, "landing"))


def _print(logs):
    for l in logs:
        print(f"{l.collection:16} {l.status:8} landing={l.qtd_lida_origem} inseridas={l.qtd_gravada_destino} "
              f"ignoradas={l.qtd_ignorada_duplicada} quarentena={l.qtd_quarentena} {l.mensagem_erro or ''}")


# COMMAND ----------
if "dbutils" in globals():                           # Databricks
    dbutils.widgets.text("repo_path", "/Workspace/Repos/<seu_usuario>/T4-INGESTAO-MODERNA-DADOS-")
    dbutils.widgets.text("collection", "")
    _print(main_databricks(spark, dbutils.widgets.get("repo_path"), dbutils.widgets.get("collection")))
elif __name__ == "__main__":                         # local
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--collection", default="")
    ap.add_argument("--workdir", default=os.path.join(ROOT, ".local_lake"))
    a = ap.parse_args()
    _print(main_local(a.workdir, a.collection))
