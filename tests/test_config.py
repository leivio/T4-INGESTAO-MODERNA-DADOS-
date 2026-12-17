import json
import os

import pytest

from mflix_ingestion.config import CollectionConfig, ConfigError, load_config

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
PIPE = os.path.join(ROOT, "config", "pipeline_config.yaml")
COLS = os.path.join(ROOT, "config", "collections.json")

pytest.importorskip("yaml")


@pytest.fixture(scope="module")
def cfg():
    return load_config(PIPE, COLS)


def test_todas_as_colecoes_configuradas(cfg):
    assert {c.collection for c in cfg.collections} == {
        "movies", "comments", "users", "theaters", "sessions", "embedded_movies"}


def test_pelo_menos_uma_incremental(cfg):
    inc = [c for c in cfg.collections if c.is_incremental]
    assert inc and all(c.campo_watermark and c.tipo_watermark for c in inc)


def test_projections_de_seguranca(cfg):
    by = {c.collection: c for c in cfg.collections}
    assert by["users"].projection == {"password": 0}
    assert by["sessions"].projection == {"jwt": 0}
    assert by["embedded_movies"].projection == {"plot_embedding": 0}


def test_destino_padrao(cfg):
    by = {c.collection: c for c in cfg.collections}
    assert by["movies"].destino == f"{cfg.catalog}.bronze.mflix_movies"
    assert cfg.control_table.endswith(".bronze.control_ingestion_log")


def test_paths(cfg):
    cc = cfg.collections[0]
    p = cfg.landing_run_path(cc, "2026-12-12", "00000000-0000-0000-0000-000000000000", "full")
    assert p.endswith(f"/{cc.database}/{cc.collection}/2026-12-12/00000000-0000-0000-0000-000000000000__full")
    assert "_staging" in cfg.staging_path(cc, "x")
    assert not cfg.staging_path(cc, "x").startswith(cfg.landing_collection_path(cc))


def test_select_e_overrides(cfg):
    sel = cfg.select("users", {"modo_carga": "", "destino": "c.s.t"})
    assert len(sel) == 1 and sel[0].destino == "c.s.t"
    assert len(cfg.select("all")) == 6
    with pytest.raises(ConfigError):
        cfg.select("nao_existe")
    with pytest.raises(ConfigError):
        cfg.select("all", {"destino": "c.s.t"})


def test_validacoes():
    ok = dict(database="db", collection="c", modo_carga="full", destino="a.b.c")
    CollectionConfig(**ok).validate()
    with pytest.raises(ConfigError):
        CollectionConfig(**{**ok, "modo_carga": "delta"}).validate()
    with pytest.raises(ConfigError):
        CollectionConfig(**{**ok, "modo_carga": "incremental"}).validate()
    with pytest.raises(ConfigError):
        CollectionConfig(**{**ok, "destino": "tabela"}).validate()
    with pytest.raises(ConfigError):
        CollectionConfig(**{**ok, "modo_carga": "incremental", "campo_watermark": "d",
                            "tipo_watermark": "datetime", "projection": {"d": 0}}).validate()


def test_credencial_no_config_e_rejeitada(tmp_path):
    bad = tmp_path / "p.json"
    bad.write_text(json.dumps({"origem": {"database": "x", "uri": "mongodb://u:p@h"},
                               "destino": {"catalog": "c", "schema_bronze": "b"}}))
    with pytest.raises(ConfigError):
        load_config(bad, COLS)


def test_sem_credenciais_nos_arquivos_de_config():
    for path in (PIPE, COLS):
        text = open(path, encoding="utf-8").read().lower()
        assert "mongodb://" not in text and "mongodb+srv://" not in text
