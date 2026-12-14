"""Configuração externalizada (R1): pipeline_config.yaml + collections.json. Nada de valor fixo no código."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, replace
from typing import Iterable, List, Optional, Tuple

from .utils import TIPOS_WATERMARK

MODOS_CARGA = ("full", "incremental")
MODOS_ORIGEM = ("mongodb", "arquivo")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class CollectionConfig:
    """Parâmetros de UMA coleção. O mesmo código processa todas (R1)."""

    database: str
    collection: str
    modo_carga: str
    destino: str
    campo_watermark: Optional[str] = None
    tipo_watermark: Optional[str] = None
    projecao_excluir: Tuple[str, ...] = ()
    ativo: bool = True
    justificativa: str = ""

    def __post_init__(self):
        if self.modo_carga not in MODOS_CARGA:
            raise ConfigError(f"[{self.collection}] modo_carga deve ser {MODOS_CARGA}, veio {self.modo_carga!r}")
        if self.modo_carga == "incremental":
            if not self.campo_watermark:
                raise ConfigError(f"[{self.collection}] carga incremental exige campo_watermark")
            if self.tipo_watermark not in TIPOS_WATERMARK:
                raise ConfigError(f"[{self.collection}] tipo_watermark deve ser {TIPOS_WATERMARK}")
        if not self.destino or "." in self.destino:
            raise ConfigError(f"[{self.collection}] destino deve ser só o nome da tabela (sem catálogo/schema)")

    @property
    def projection(self) -> Optional[dict]:
        """Projection do MongoDB: campos excluídos na origem (pushdown, R2)."""
        return {c: 0 for c in self.projecao_excluir} or None

    @property
    def incremental(self) -> bool:
        return self.modo_carga == "incremental"


@dataclass(frozen=True)
class PipelineConfig:
    catalog: str
    landing_schema: str
    landing_volume: str
    bronze_schema: str
    control_table: str
    modo_origem: str
    database: str
    secret_scope: str
    secret_key: str
    dump_path: str
    source_path_label_mongodb: str
    source_path_label_arquivo: str
    server_selection_timeout_ms: int = 15_000
    batch_size: int = 5_000
    docs_por_arquivo: int = 10_000
    max_retries: int = 3
    backoff_base_seg: float = 2.0
    max_files_per_trigger: int = 50
    limiar_divergencia_pct: float = 1.0

    def __post_init__(self):
        if self.modo_origem not in MODOS_ORIGEM:
            raise ConfigError(f"origem.modo deve ser {MODOS_ORIGEM}, veio {self.modo_origem!r}")
        for nome in ("batch_size", "docs_por_arquivo", "max_files_per_trigger"):
            if getattr(self, nome) <= 0:
                raise ConfigError(f"{nome} deve ser maior que zero")

    @property
    def landing_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.landing_schema}/{self.landing_volume}"

    @property
    def checkpoint_root(self) -> str:
        return f"{self.landing_root}/_checkpoints"

    @property
    def control_table_fqn(self) -> str:
        return f"{self.catalog}.{self.bronze_schema}.{self.control_table}"

    @property
    def source_path_label(self) -> str:
        """Valor da coluna _source_path (R4)."""
        return self.source_path_label_mongodb if self.modo_origem == "mongodb" else self.source_path_label_arquivo

    def bronze_table(self, col: CollectionConfig) -> str:
        return f"{self.catalog}.{self.bronze_schema}.{col.destino}"


def _load_yaml(path: str) -> dict:
    try:
        import yaml
    except ImportError as exc:  # pragma: no cover
        raise ConfigError("pyyaml não instalado: rode %pip install pyyaml") from exc
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def load_pipeline_config(path: str, overrides: Optional[dict] = None) -> PipelineConfig:
    raw = _load_yaml(path)
    try:
        cat, origem = raw["catalogo"], raw["origem"]
        extracao, qualidade = raw.get("extracao", {}), raw.get("qualidade", {})
        bronze = raw.get("bronze", {})
        cfg = PipelineConfig(
            catalog=cat["catalog"],
            landing_schema=cat["landing_schema"],
            landing_volume=cat["landing_volume"],
            bronze_schema=cat["bronze_schema"],
            control_table=cat["control_table"],
            modo_origem=origem["modo"],
            database=origem["database"],
            secret_scope=origem["secret_scope"],
            secret_key=origem["secret_key"],
            dump_path=origem["dump_path"],
            source_path_label_mongodb=origem.get("source_path_label_mongodb", "mongodb"),
            source_path_label_arquivo=origem.get("source_path_label_arquivo", "arquivo_dump"),
            server_selection_timeout_ms=int(origem.get("server_selection_timeout_ms", 15_000)),
            batch_size=int(extracao.get("batch_size", 5_000)),
            docs_por_arquivo=int(extracao.get("docs_por_arquivo", 10_000)),
            max_retries=int(extracao.get("max_retries", 3)),
            backoff_base_seg=float(extracao.get("backoff_base_seg", 2)),
            max_files_per_trigger=int(bronze.get("max_files_per_trigger", 50)),
            limiar_divergencia_pct=float(qualidade.get("limiar_divergencia_pct", 1.0)),
        )
    except KeyError as exc:
        raise ConfigError(f"chave obrigatória ausente em {path}: {exc}") from exc
    if overrides:
        cfg = replace(cfg, **{k: v for k, v in overrides.items() if v not in (None, "")})
    return cfg


def load_collections(path: str, database: str, somente: Optional[Iterable[str]] = None) -> List[CollectionConfig]:
    """Lê collections.json. `somente` filtra por nome (ex.: só 'comments' na Execução 2)."""
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    cols = [
        CollectionConfig(
            database=item.get("database", database),
            collection=item["collection"],
            modo_carga=item["modo_carga"],
            destino=item["destino"],
            campo_watermark=item.get("campo_watermark"),
            tipo_watermark=item.get("tipo_watermark"),
            projecao_excluir=tuple(item.get("projecao_excluir", [])),
            ativo=bool(item.get("ativo", True)),
            justificativa=item.get("justificativa", ""),
        )
        for item in raw["colecoes"]
    ]
    nomes = [c.collection for c in cols]
    if len(nomes) != len(set(nomes)):
        raise ConfigError("coleção repetida em collections.json")
    filtro = {s.strip() for s in (somente or []) if s and s.strip()}
    desconhecidas = filtro - set(nomes)
    if desconhecidas:
        raise ConfigError(f"coleções não configuradas: {sorted(desconhecidas)}")
    return [c for c in cols if c.ativo and (not filtro or c.collection in filtro)]


def load_all(config_dir: str, somente: Optional[Iterable[str]] = None, overrides: Optional[dict] = None):
    cfg = load_pipeline_config(os.path.join(config_dir, "pipeline_config.yaml"), overrides)
    cols = load_collections(os.path.join(config_dir, "collections.json"), cfg.database, somente)
    return cfg, cols


def parse_lista(valor: Optional[str]) -> List[str]:
    """'comments, movies' -> ['comments', 'movies'] (para widgets)."""
    return [v.strip() for v in (valor or "").split(",") if v.strip()]
