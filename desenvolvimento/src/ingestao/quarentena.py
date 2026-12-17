"""Persistência de documentos que não puderam ser serializados."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Iterable

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from .configuracao import ConfiguracaoDatabricks
from .extracao import DocumentoInvalido

_IDENTIFICADOR_SQL = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ESQUEMA_QUARENTENA = StructType(
    [
        StructField("_ingestion_id", StringType(), nullable=False),
        StructField("collection", StringType(), nullable=False),
        StructField("_source_id", StringType(), nullable=True),
        StructField("_rescued_document", StringType(), nullable=False),
        StructField("_error_message", StringType(), nullable=False),
        StructField("_quarantined_at", TimestampType(), nullable=False),
    ]
)


class GravadorQuarentena:
    """Grava a representação recuperada do documento e o motivo da falha."""

    def __init__(
        self,
        spark: SparkSession,
        configuracao: ConfiguracaoDatabricks,
        tabela: str,
    ) -> None:
        self._spark = spark
        self._catalogo, self._esquema, self._tabela = _separar_tabela(tabela)
        _validar_identificador(configuracao.catalogo)
        _validar_identificador(configuracao.esquema_quarentena)

    def gravar(
        self,
        identificador_execucao: str,
        colecao: str,
        documentos: Iterable[DocumentoInvalido],
    ) -> int:
        linhas = [
            (
                identificador_execucao,
                colecao,
                documento.identificador_origem,
                documento.conteudo_recuperado,
                documento.mensagem_erro,
                datetime.now(timezone.utc),
            )
            for documento in documentos
        ]
        if not linhas:
            return 0

        nome_esquema = f"`{self._catalogo}`.`{self._esquema}`"
        nome_tabela = f"`{self._catalogo}`.`{self._esquema}`.`{self._tabela}`"
        self._spark.sql(f"CREATE SCHEMA IF NOT EXISTS {nome_esquema}")
        (
            self._spark.createDataFrame(linhas, schema=_ESQUEMA_QUARENTENA)
            .write.format("delta")
            .mode("append")
            .saveAsTable(nome_tabela)
        )
        return len(linhas)


def _separar_tabela(nome: str) -> tuple[str, str, str]:
    partes = nome.split(".")
    if len(partes) != 3:
        raise ValueError("A tabela de quarentena deve ser catalogo.esquema.tabela")
    return tuple(_validar_identificador(parte.strip("`")) for parte in partes)  # type: ignore[return-value]


def _validar_identificador(valor: str) -> str:
    if not _IDENTIFICADOR_SQL.fullmatch(valor):
        raise ValueError(f"Identificador SQL inválido: {valor!r}")
    return valor
