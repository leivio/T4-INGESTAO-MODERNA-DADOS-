import os

import pytest

from mflix_ingestion.config import CollectionConfig, ConfigError, load_all, parse_lista
from mflix_ingestion.quality import avaliar

RAIZ = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


# ------------------------------------------------------------------ config real do repositório
def test_config_do_repositorio_e_valida():
    cfg, cols = load_all(os.path.join(RAIZ, "config"))
    nomes = [c.collection for c in cols]
    assert nomes == ["movies", "comments", "users", "theaters", "sessions", "embedded_movies"]
    assert any(c.incremental for c in cols)
    por_nome = {c.collection: c for c in cols}
    assert por_nome["users"].projection == {"password": 0}
    assert por_nome["sessions"].projection == {"jwt": 0}
    assert por_nome["embedded_movies"].projection == {"plot_embedding": 0}
    assert cfg.control_table_fqn.endswith(".control_ingestion_log")


def test_config_sem_credenciais():
    for nome in ("pipeline_config.yaml", "collections.json"):
        texto = open(os.path.join(RAIZ, "config", nome), encoding="utf-8").read().lower()
        assert "mongodb://" not in texto and "mongodb+srv://" not in texto
        assert "password:" not in texto


def test_filtro_de_colecoes_e_override():
    cfg, cols = load_all(os.path.join(RAIZ, "config"), somente=["comments"], overrides={"modo_origem": "arquivo"})
    assert [c.collection for c in cols] == ["comments"] and cfg.modo_origem == "arquivo"
    with pytest.raises(ConfigError):
        load_all(os.path.join(RAIZ, "config"), somente=["nao_existe"])


def test_validacoes_de_colecao():
    with pytest.raises(ConfigError):
        CollectionConfig(database="d", collection="c", modo_carga="incremental", destino="c")
    with pytest.raises(ConfigError):
        CollectionConfig(database="d", collection="c", modo_carga="delta", destino="c")
    with pytest.raises(ConfigError):
        CollectionConfig(database="d", collection="c", modo_carga="full", destino="bronze.c")


def test_parse_lista():
    assert parse_lista(" comments , movies,") == ["comments", "movies"]
    assert parse_lista("") == []


# ------------------------------------------------------------------ regra de status (R8)
def _m(**k):
    base = {"qtd_landing": 10, "qtd_source_id_nulo": 0, "qtd_duplicados_lote": 0, "divergencia_acumulada_pct": 0.0}
    base.update(k)
    return base


def test_tudo_ok_e_success():
    assert avaliar(_m(), 10, 1.0).status == "SUCCESS"


def test_origem_diferente_da_landing_e_failed():
    r = avaliar(_m(qtd_landing=9), 10, 1.0)
    assert r.status == "FAILED" and "origem x landing" in r.mensagem


@pytest.mark.parametrize("ajuste", [{"qtd_source_id_nulo": 1}, {"qtd_duplicados_lote": 2},
                                    {"divergencia_acumulada_pct": 1.5}])
def test_problemas_de_qualidade_viram_partial(ajuste):
    assert avaliar(_m(**ajuste), 10, 1.0).status == "PARTIAL"


def test_divergencia_no_limite_e_aceita():
    assert avaliar(_m(divergencia_acumulada_pct=1.0), 10, 1.0).status == "SUCCESS"



def test_diff_de_campos_para_schema_drift():
    from mflix_ingestion.quality import diff_campos
    assert diff_campos(None, ["_id", "a"]) == ([], [])
    assert diff_campos(["_id", "a", "b"], ["_id", "a", "c"]) == (["c"], ["b"])
