# Databricks notebook source
"""Job 1 — Extração: MongoDB -> Landing (volume).

Parâmetros (widgets ou argv): repo_path, collection (opcional; vazio = todas as coleções do JSON).
Um único código para todas as coleções (R1); tudo vem de config/.
"""
import sys


def build_landing_path(cfg: dict) -> str:
    t = cfg["target"]
    return f"/Volumes/{t['catalog']}/{t['landing_schema']}/{t['landing_volume']}"


def main(spark, dbutils, repo_path: str, only_collection: str = ""):
    sys.path.insert(0, repo_path)
    from src.config import load_collections, load_pipeline_config
    from src.control import DeltaControl
    from src.extractor import MongoExtractor
    from src.loader import BronzeWriter, LandingWriter
    from src.pipeline import IngestionPipeline

    cfg = load_pipeline_config(f"{repo_path}/config/pipeline_config.yaml")
    colecoes = load_collections(f"{repo_path}/config/collections.json")
    if only_collection:
        colecoes = [c for c in colecoes if c.collection == only_collection]

    uri = dbutils.secrets.get(scope=cfg["source"]["secret_scope"], key=cfg["source"]["secret_key_uri"])
    extractor = MongoExtractor(uri, cfg["resources"])
    t = cfg["target"]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {t['catalog']}.{t['bronze_schema']}")
    control = DeltaControl(spark, cfg)
    control.ensure_table()
    pipeline = IngestionPipeline(
        extractor, LandingWriter(build_landing_path(cfg)), control,
        bronze=BronzeWriter(spark, cfg), cfg=cfg,
    )

    try:
        return [pipeline.run(p) for p in colecoes]
    finally:
        extractor.close()


# COMMAND ----------
# Execução no Databricks (cole/rode no notebook)
if "dbutils" in globals():
    dbutils.widgets.text("repo_path", "/Workspace/Repos/<seu_usuario>/T4-INGESTAO-MODERNA-DADOS-")
    dbutils.widgets.text("collection", "")
    logs = main(spark, dbutils, dbutils.widgets.get("repo_path"), dbutils.widgets.get("collection"))
    for l in logs:
        print(l.collection, l.load_type, l.status, "lidas:", l.qtd_lida_origem, "inseridas:", l.qtd_gravada_destino,
              "ignoradas:", l.qtd_ignorada_duplicada, "quarentena:", l.qtd_quarentena, l.mensagem_erro or "")
