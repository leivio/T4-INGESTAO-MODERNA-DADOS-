"""Carrega parâmetros externos e seleciona coleções sem duplicar código."""
import json
from pathlib import Path
import yaml
from .core import validate_config


def read_config(root, name="collections.json", selection="all"):
    if Path(name).name != name or not name.endswith(".json"):
        raise ValueError("Nome de configuração inválido")
    folder = Path(root) / "config"
    with (folder / "pipeline_config.yaml").open(encoding="utf-8") as f:
        general = yaml.safe_load(f)
    with (folder / name).open(encoding="utf-8") as f:
        cfg = {**general, **json.load(f)}
    validate_config(cfg)
    if selection != "all":
        cfg["collections"] = [c for c in cfg["collections"] if c["collection"] == selection]
        if not cfg["collections"]:
            raise ValueError("Coleção não configurada")
    return cfg
