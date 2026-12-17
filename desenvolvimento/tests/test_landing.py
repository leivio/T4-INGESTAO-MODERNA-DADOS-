"""Testes locais da gravação de lotes JSONL particionados por dia."""

from pathlib import Path

import pytest

from ingestao.extracao import DocumentoExtraido
from ingestao.landing import GravadorLanding


def test_grava_documentos_em_jsonl_por_colecao_e_periodo(tmp_path: Path) -> None:
    gravador = GravadorLanding(str(tmp_path))
    assert not gravador.tem_arquivos("sample_mflix", "comments")
    documentos = (
        DocumentoExtraido("1", '{"_id": {"$oid": "1"}}', None),
        DocumentoExtraido("2", '{"_id": {"$oid": "2"}}', None),
    )

    caminho = gravador.gravar_lote(
        banco_dados="sample_mflix",
        colecao="comments",
        identificador_execucao="execucao-123",
        numero_lote=1,
        documentos=documentos,
    )

    assert caminho is not None
    arquivo = Path(caminho)
    assert arquivo.is_file()
    partes = arquivo.relative_to(tmp_path).parts
    assert partes[:2] == ("sample_mflix", "comments")
    assert len(partes) == 6
    assert len(partes[2]) == 4
    assert partes[3].startswith(partes[2] + "-")
    assert partes[4].startswith(partes[3] + "-")
    assert arquivo.name.endswith("-lote-00001.jsonl")
    assert len(arquivo.read_text(encoding="utf-8").splitlines()) == 2
    assert gravador.tem_arquivos("sample_mflix", "comments")


def test_nao_cria_arquivo_para_lote_vazio(tmp_path: Path) -> None:
    gravador = GravadorLanding(str(tmp_path))

    assert gravador.gravar_lote(
        banco_dados="sample_mflix",
        colecao="comments",
        identificador_execucao="execucao-123",
        numero_lote=1,
        documentos=(),
    ) is None
    assert not list(tmp_path.rglob("*.jsonl"))


@pytest.mark.parametrize("segmento", ["../fora", "colecao/com-barra", ""])
def test_rejeita_segmento_inseguro(tmp_path: Path, segmento: str) -> None:
    gravador = GravadorLanding(str(tmp_path))

    with pytest.raises(ValueError, match="Segmento inválido"):
        gravador.gravar_lote(
            banco_dados="sample_mflix",
            colecao=segmento,
            identificador_execucao="execucao-123",
            numero_lote=1,
            documentos=(DocumentoExtraido("1", "{}", None),),
        )
