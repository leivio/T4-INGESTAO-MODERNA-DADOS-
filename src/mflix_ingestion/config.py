"""Configuração externalizada da pipeline (R1).

Nada de parâmetro de negócio fica hardcoded no código: tudo vem de
config/pipeline_config.yaml + config/collections.json, opcionalmente
sobrescrito por widgets do notebook/job.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

VALID_LOAD_TYPES = ("full", "incremental")
VALID_WATERMARK_TYPES = ("datetime", "string", "number")


class ConfigError(ValueError):
    """Configuração inválida."""


@dataclass(frozen=True)
class CollectionConfig:
    """Parâmetros de ingestão de UMA coleção (database, collection, modo_carga,
    campo_watermark, destino exigidos pelo R1)."""

    database: str
    collection: str
    modo_carga: str
    destino: str
    campo_watermark: str | None = None
    tipo_watermark: str | None = None
    batch_size: int = 2000
    projection: dict | None = None
    ativo: bool = True

    @property
    def is_incremental(self) -> bool:
        return self.modo_carga == "incremental"

    def validate(self) -> "CollectionConfig":
        if not self.database or not self.collection:
            raise ConfigError("database e collection são obrigatórios")
        if self.modo_carga not in VALID_LOAD_TYPES:
            raise ConfigError(
                f"[{self.collection}] modo_carga inválido: {self.modo_carga!r} "
                f"(use {VALID_LOAD_TYPES})"
            )
        if self.is_incremental:
            if not self.campo_watermark:
                raise ConfigError(f"[{self.collection}] modo incremental exige campo_watermark")
            if self.tipo_watermark not in VALID_WATERMARK_TYPES:
                raise ConfigError(
                    f"[{self.collection}] tipo_watermark inválido: {self.tipo_watermark!r} "
                    f"(use {VALID_WATERMARK_TYPES})"
                )
        if self.projection and self.campo_watermark:
            excluded = [k for k, v in self.projection.items() if v in (0, False)]
            if self.campo_watermark in excluded:
                raise ConfigError(
                    f"[{self.collection}] a projection não pode excluir o campo_watermark"
                )
        if int(self.batch_size) <= 0:
            raise ConfigError(f"[{self.collection}] batch_size deve ser > 0")
        if self.destino.count(".") != 2:
            raise ConfigError(
                f"[{self.collection}] destino deve ser catalog.schema.tabela: {self.destino!r}"
            )
        return self


@dataclass(frozen=True)
class PipelineConfig:
    pipeline: dict
    origem: dict
    destino: dict
    extracao: dict
    bronze: dict
    qualidade: dict
    collections: tuple[CollectionConfig, ...] = field(default_factory=tuple)

    # ------------------------------------------------------------------ nomes
    @property
    def pipeline_name(self) -> str:
        return self.pipeline.get("nome", "mflix_bronze_ingestion")

    @property
    def source_path(self) -> str:
        return self.origem.get("source_path", "mongodb_atlas")

    @property
    def catalog(self) -> str:
        return self.destino["catalog"]

    @property
    def control_table(self) -> str:
        return f"{self.catalog}.{self.destino['schema_bronze']}.{self.destino['tabela_controle']}"

    # ------------------------------------------------------------------ paths
    @property
    def landing_root(self) -> str:
        d = self.destino
        return f"/Volumes/{d['catalog']}/{d['schema_landing']}/{d['volume_landing']}"

    @property
    def state_root(self) -> str:
        d = self.destino
        return f"/Volumes/{d['catalog']}/{d['schema_bronze']}/{d['volume_estado']}"

    def landing_collection_path(self, cc: CollectionConfig) -> str:
        """Diretório monitorado pelo Auto Loader para a coleção."""
        return f"{self.landing_root}/{cc.database}/{cc.collection}"

    def landing_run_path(self, cc: CollectionConfig, ingestion_date: str,
                         run_id: str, load_type: str) -> str:
        """<landing>/<db>/<collection>/<YYYY-MM-DD>/<run_id>__<load_type>/part-NNNNN.jsonl"""
        return f"{self.landing_collection_path(cc)}/{ingestion_date}/{run_id}__{load_type}"

    def staging_path(self, cc: CollectionConfig, run_id: str) -> str:
        """Fora do diretório monitorado: arquivos só ficam visíveis após publish()."""
        return f"{self.landing_root}/_staging/{run_id}/{cc.database}/{cc.collection}"

    def manifest_dir(self, cc: CollectionConfig) -> str:
        return f"{self.landing_root}/_manifests/{cc.database}/{cc.collection}"

    def checkpoint_path(self, cc: CollectionConfig) -> str:
        return f"{self.state_root}/checkpoints/{cc.database}/{cc.collection}"

    def schema_path(self, cc: CollectionConfig) -> str:
        return f"{self.state_root}/schemas/{cc.database}/{cc.collection}"

    # -------------------------------------------------------------- seleção
    def select(self, collection: str | None = None, overrides: dict | None = None
               ) -> list[CollectionConfig]:
        """Retorna as coleções a processar.

        collection: None/''/'all' => todas as ativas; ou nome único; ou lista 'a,b'.
        overrides:  valores vindos de widgets (modo_carga, campo_watermark,
                    tipo_watermark, destino, database). Só fazem sentido para
                    uma coleção específica, exceto modo_carga/database.
        """
        overrides = {k: v for k, v in (overrides or {}).items() if v not in (None, "")}
        if collection and collection.strip().lower() != "all":
            wanted = {c.strip() for c in collection.split(",") if c.strip()}
            selected = [c for c in self.collections if c.collection in wanted]
            missing = wanted - {c.collection for c in selected}
            if missing:
                raise ConfigError(f"Coleções não configuradas: {sorted(missing)}")
        else:
            selected = [c for c in self.collections if c.ativo]
            per_collection = {"destino", "campo_watermark", "tipo_watermark"} & overrides.keys()
            if per_collection:
                raise ConfigError(
                    f"Overrides {sorted(per_collection)} exigem uma coleção específica"
                )
        return [replace(c, **overrides).validate() if overrides else c for c in selected]


# ---------------------------------------------------------------------- load
def _read_structured(path: str | Path) -> dict:
    path = Path(path)
    text = path.read_text(encoding="utf-8")
    if path.suffix.lower() in (".yaml", ".yml"):
        import yaml  # pyyaml

        return yaml.safe_load(text) or {}
    return json.loads(text)


def build_collections(raw: dict, default_database: str, destino: dict
                      ) -> tuple[CollectionConfig, ...]:
    defaults = {k: v for k, v in raw.get("defaults", {}).items() if not k.startswith("_")}
    result = []
    for item in raw.get("collections", []):
        item = {k: v for k, v in item.items() if not k.startswith("_")}
        merged: dict[str, Any] = {**defaults, **item}
        merged.setdefault("database", default_database)
        merged.setdefault(
            "destino",
            f"{destino['catalog']}.{destino['schema_bronze']}."
            f"{destino.get('prefixo_tabela', '')}{merged['collection']}",
        )
        result.append(CollectionConfig(**merged).validate())
    names = [c.collection for c in result]
    if len(names) != len(set(names)):
        raise ConfigError("Coleção duplicada em collections.json")
    return tuple(result)


def load_config(pipeline_path: str | Path, collections_path: str | Path) -> PipelineConfig:
    raw = _read_structured(pipeline_path)
    for section in ("origem", "destino"):
        if section not in raw:
            raise ConfigError(f"Seção obrigatória ausente em {pipeline_path}: {section}")
    origem = raw["origem"]
    if any(k in str(origem).lower() for k in ("mongodb://", "mongodb+srv://", "password")):
        raise ConfigError("Credencial detectada no arquivo de configuração. Use secrets.")
    collections = build_collections(
        _read_structured(collections_path), origem["database"], raw["destino"]
    )
    return PipelineConfig(
        pipeline=raw.get("pipeline", {}),
        origem=origem,
        destino=raw["destino"],
        extracao=raw.get("extracao", {}),
        bronze=raw.get("bronze", {}),
        qualidade=raw.get("qualidade", {}),
        collections=collections,
    )
