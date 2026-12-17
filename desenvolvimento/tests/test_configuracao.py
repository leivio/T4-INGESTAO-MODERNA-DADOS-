"""Testes das configurações sem dependência de Atlas ou Databricks."""

import json
from pathlib import Path

import pytest

from ingestao.configuracao import ErroConfiguracao, carregar_configuracoes

RAIZ_PROJETO = Path(__file__).parents[1]


def test_carrega_as_seis_colecoes_do_projeto() -> None:
    configuracao = carregar_configuracoes(RAIZ_PROJETO / "config")

    assert len(configuracao.colecoes) == 6
    assert len(configuracao.colecoes_habilitadas) == 6
    assert configuracao.databricks.caminho_volume_landing == (
        "/Volumes/meucatalogo/landing/files"
    )
    assert configuracao.obter_colecao("comments").modo_carga == "incremental"
    assert configuracao.obter_colecao("comments").campo_watermark == "date"


def test_rejeita_colecao_incremental_sem_watermark(tmp_path: Path) -> None:
    _copiar_configuracao_pipeline(tmp_path)
    colecoes = {
        "colecoes": [
            {
                "colecao": "comments",
                "modo_carga": "incremental",
                "campo_watermark": None,
                "destino": "comments",
                "tamanho_lote": 100,
                "particoes_saida": 1,
                "projecao": None,
                "habilitada": True,
            }
        ]
    }
    (tmp_path / "collections.json").write_text(
        json.dumps(colecoes), encoding="utf-8"
    )

    with pytest.raises(ErroConfiguracao, match="sem campo_watermark"):
        carregar_configuracoes(tmp_path)


def test_rejeita_colecao_duplicada(tmp_path: Path) -> None:
    _copiar_configuracao_pipeline(tmp_path)
    item = {
        "colecao": "movies",
        "modo_carga": "full",
        "campo_watermark": None,
        "destino": "movies",
        "tamanho_lote": 100,
        "particoes_saida": 1,
        "projecao": None,
        "habilitada": True,
    }
    (tmp_path / "collections.json").write_text(
        json.dumps({"colecoes": [item, item]}), encoding="utf-8"
    )

    with pytest.raises(ErroConfiguracao, match="Coleção duplicada"):
        carregar_configuracoes(tmp_path)


def _copiar_configuracao_pipeline(destino: Path) -> None:
    origem = RAIZ_PROJETO / "config" / "pipeline_config.yaml"
    (destino / "pipeline_config.yaml").write_text(
        origem.read_text(encoding="utf-8"), encoding="utf-8"
    )
