"""Helpers de execução no Databricks (widgets -> parâmetros da pipeline).

Mantém os notebooks/jobs finos: eles só leem widgets e chamam a pipeline.
"""
from __future__ import annotations

import logging
import os

from .config import CollectionConfig, PipelineConfig, load_config

WIDGET_OVERRIDES = ("database", "modo_carga", "campo_watermark", "tipo_watermark", "destino")


def configure_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s - %(message)s",
                        force=True)
    logging.getLogger("py4j").setLevel(logging.WARNING)


def define_widgets(dbutils, config_dir_default: str = "../config") -> None:
    """Widgets padrão dos jobs: parâmetros do R1 (database, collection,
    modo_carga, campo_watermark, destino). Vazio = usa o arquivo de config."""
    dbutils.widgets.text("config_dir", config_dir_default, "00. Diretório de config")
    dbutils.widgets.text("collection", "all", "01. collection (all | nome | a,b)")
    dbutils.widgets.text("database", "", "02. database (override)")
    dbutils.widgets.dropdown("modo_carga", "", ["", "full", "incremental"], "03. modo_carga (override)")
    dbutils.widgets.text("campo_watermark", "", "04. campo_watermark (override)")
    dbutils.widgets.dropdown("tipo_watermark", "", ["", "datetime", "string", "number"],
                             "05. tipo_watermark (override)")
    dbutils.widgets.text("destino", "", "06. destino catalog.schema.tabela (override)")


def resolve(dbutils) -> tuple[PipelineConfig, list[CollectionConfig]]:
    get = dbutils.widgets.get
    config_dir = os.path.abspath(get("config_dir"))
    cfg = load_config(os.path.join(config_dir, "pipeline_config.yaml"),
                      os.path.join(config_dir, "collections.json"))
    overrides = {k: get(k) for k in WIDGET_OVERRIDES}
    return cfg, cfg.select(get("collection"), overrides)


def mongo_uri(dbutils, cfg: PipelineConfig) -> str:
    """Lê a URI do Secret Scope. Nunca imprimir o valor."""
    return dbutils.secrets.get(scope=cfg.origem["secret_scope"], key=cfg.origem["secret_key"])
