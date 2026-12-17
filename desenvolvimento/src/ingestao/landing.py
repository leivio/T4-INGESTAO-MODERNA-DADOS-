"""Grava documentos MongoDB brutos em arquivos JSONL no Volume Landing."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
from typing import Iterable

from .extracao import DocumentoExtraido


class GravadorLanding:
    """Persiste cada lote como um JSONL imutável em partições diárias."""

    def __init__(self, caminho_volume: str) -> None:
        self._caminho_volume = Path(caminho_volume.rstrip("/"))

    def tem_arquivos(self, banco_dados: str, colecao: str) -> bool:
        """Indica se a coleção já possui histórico no Volume Landing."""

        _validar_segmento(banco_dados)
        _validar_segmento(colecao)
        diretorio = self._caminho_volume / banco_dados / colecao
        return (
            diretorio.is_dir()
            and next(diretorio.rglob("*.jsonl"), None) is not None
        )

    def gravar_lote(
        self,
        *,
        banco_dados: str,
        colecao: str,
        identificador_execucao: str,
        numero_lote: int,
        documentos: Iterable[DocumentoExtraido],
    ) -> str | None:
        documentos = tuple(documentos)
        if not documentos:
            return None

        _validar_segmento(banco_dados)
        _validar_segmento(colecao)
        _validar_segmento(identificador_execucao)
        if numero_lote < 1:
            raise ValueError("numero_lote deve ser positivo")

        agora = datetime.now(timezone.utc)
        diretorio_periodo = self._caminho_volume / banco_dados / colecao / (
            f"{agora:%Y}/{agora:%Y-%m}/{agora:%Y-%m-%d}"
        )
        diretorio_periodo.mkdir(parents=True, exist_ok=True)
        nome_arquivo = (
            f"{banco_dados}-{colecao}-{agora:%Y%m%dT%H%M%S}-"
            f"{identificador_execucao}-lote-{numero_lote:05d}.jsonl"
        )
        destino = diretorio_periodo / nome_arquivo
        temporario = destino.with_suffix(".jsonl.tmp")
        conteudo = "\n".join(item.documento_bruto for item in documentos) + "\n"

        with temporario.open("x", encoding="utf-8", newline="\n") as arquivo:
            arquivo.write(conteudo)
        temporario.replace(destino)
        return str(destino)


def _validar_segmento(valor: str) -> None:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", valor):
        raise ValueError(f"Segmento inválido para caminho de Volume: {valor!r}")
