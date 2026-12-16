"""Execução local da pipeline (Delta Lake em disco via `deltalake`) — alternativa ao Databricks.

Uso:
    set MONGO_URI=mongodb://usuario:senha@host:27017/?directConnection=true   (nunca versionar)
    python jobs/run_local.py [--collection comments] [--workdir .local_lake] [--log]

A URI vem SEMPRE da variável de ambiente MONGO_URI. Mesmo `IngestionPipeline`/extractor/quality
do job Databricks; só trocam control/bronze (src/local_backend.py) e a landing (pasta local).
"""
import argparse
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from src.config import load_collections, load_pipeline_config  # noqa: E402
from src.extractor import MongoExtractor  # noqa: E402
from src.loader import LandingWriter  # noqa: E402
from src.local_backend import LocalBronzeWriter, LocalControl  # noqa: E402
from src.pipeline import IngestionPipeline  # noqa: E402


def run(uri: str, workdir: str, only: str = "") -> list:
    cfg = load_pipeline_config(os.path.join(ROOT, "config", "pipeline_config.yaml"))
    colecoes = load_collections(os.path.join(ROOT, "config", "collections.json"))
    if only:
        colecoes = [c for c in colecoes if c.collection == only]
    lake = os.path.join(workdir, "lake")
    control = LocalControl(lake, cfg)
    control.ensure_table()
    extractor = MongoExtractor(uri, cfg["resources"])
    try:
        pipeline = IngestionPipeline(
            extractor, LandingWriter(os.path.join(workdir, "landing")), control,
            bronze=LocalBronzeWriter(lake, cfg), cfg=cfg,
        )
        return [pipeline.run(p) for p in colecoes]
    finally:
        extractor.close()


def print_log(workdir: str):
    cfg = load_pipeline_config(os.path.join(ROOT, "config", "pipeline_config.yaml"))
    t = LocalControl(os.path.join(workdir, "lake"), cfg).read_all().sort_by("start_time")
    cols = ["_ingestion_id", "collection", "load_type", "watermark_inicial", "watermark_final",
            "qtd_lida_origem", "qtd_gravada_destino", "qtd_ignorada_duplicada", "start_time",
            "duracao_seg", "status", "mensagem_erro"]
    for r in t.select(cols).to_pylist():
        r["_ingestion_id"] = r["_ingestion_id"][:8]
        print(" | ".join(str(r[c]) for c in cols))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--collection", default="")
    ap.add_argument("--workdir", default=os.path.join(ROOT, ".local_lake"))
    ap.add_argument("--log", action="store_true", help="só imprime o control_ingestion_log")
    a = ap.parse_args()
    if a.log:
        return print_log(a.workdir)
    uri = os.environ.get("MONGO_URI")
    if not uri:
        sys.exit("Defina a variável de ambiente MONGO_URI (a URI não é versionada).")
    for l in run(uri, a.workdir, a.collection):
        print(f"{l.collection:16} {l.load_type:11} {l.status:8} lidas={l.qtd_lida_origem} "
              f"inseridas={l.qtd_gravada_destino} ignoradas={l.qtd_ignorada_duplicada} "
              f"quarentena={l.qtd_quarentena} wm={l.watermark_final} {l.mensagem_erro or ''}")


if __name__ == "__main__":
    main()
