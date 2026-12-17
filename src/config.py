"""Leitura e validação da configuração compartilhada pelos notebooks."""

import json
import re
from pathlib import Path

import yaml


CONFIG_DIR = Path(__file__).resolve().parents[1] / "config"
TABLE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){2}")


def load_settings(path=CONFIG_DIR / "pipeline_config.yaml"):
    with Path(path).open(encoding="utf-8") as stream:
        settings = yaml.safe_load(stream)

    required = ("landing_path", "control_table", "secret_scope", "secret_key")
    if not isinstance(settings, dict) or any(
        not isinstance(settings.get(field), str) or not settings[field].strip()
        for field in required
    ):
        raise ValueError("Configuração geral incompleta")
    if not TABLE_NAME.fullmatch(settings["control_table"]):
        raise ValueError("A tabela de controle deve ter catálogo, schema e nome válidos")
    return settings


def load_collections(path=CONFIG_DIR / "collections.json"):
    with Path(path).open(encoding="utf-8") as stream:
        collections = json.load(stream)

    if not isinstance(collections, list) or not collections:
        raise ValueError("Informe ao menos uma coleção")

    targets = set()
    required = ("database", "collection", "modo_carga", "destino")
    for index, config in enumerate(collections, 1):
        if not isinstance(config, dict) or any(
            not isinstance(config.get(field), str) or not config[field].strip()
            for field in required
        ) or "campo_watermark" not in config:
            raise ValueError(f"Configuração de coleção incompleta na posição {index}")
        mode = config["modo_carga"]
        watermark = config["campo_watermark"]
        target = config["destino"]
        if mode == "incremental" and (not isinstance(watermark, str) or not watermark.strip()):
            raise ValueError(f"Carga incremental sem campo de watermark na posição {index}")
        if mode not in {"full", "incremental"} or (mode == "full" and watermark is not None):
            raise ValueError(f"Modo de carga inválido na posição {index}")
        if not TABLE_NAME.fullmatch(target) or target.casefold() in targets:
            raise ValueError(f"Destino inválido ou repetido na posição {index}")
        targets.add(target.casefold())

    return collections
