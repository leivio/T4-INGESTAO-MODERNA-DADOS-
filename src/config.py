"""Carregamento da configuração externalizada (R1)."""
import json
from dataclasses import dataclass
from typing import Optional

import yaml

VALID_MODES = {"full", "incremental"}
VALID_WM_TYPES = {"datetime", "string"}


@dataclass
class CollectionParams:
    database: str
    collection: str
    modo_carga: str                      # 'full' | 'incremental'
    campo_watermark: Optional[str]
    destino: str
    projection: Optional[dict] = None
    batch_size: Optional[int] = None
    tipo_watermark: str = "datetime"     # tipo BSON do campo na origem: datetime | string

    def __post_init__(self):
        if self.modo_carga not in VALID_MODES:
            raise ValueError(f"{self.collection}: modo_carga inválido '{self.modo_carga}'")
        if self.tipo_watermark not in VALID_WM_TYPES:
            raise ValueError(f"{self.collection}: tipo_watermark inválido '{self.tipo_watermark}'")
        if self.modo_carga == "incremental" and not self.campo_watermark:
            raise ValueError(f"{self.collection}: incremental exige campo_watermark")


def load_pipeline_config(path: str) -> dict:
    """Lê pipeline_config.yaml."""
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_collections(path: str) -> list[CollectionParams]:
    """Lê collections.json e devolve uma lista de CollectionParams."""
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    db = raw["database"]
    return [
        CollectionParams(
            database=db,
            collection=c["collection"],
            modo_carga=c["modo_carga"],
            campo_watermark=c.get("campo_watermark"),
            destino=c["destino"],
            projection=c.get("projection"),
            batch_size=c.get("batch_size"),
            tipo_watermark=c.get("tipo_watermark", "datetime"),
        )
        for c in raw["collections"]
    ]
