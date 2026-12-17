"""Grava documentos brutos em tabelas Delta Bronze append-only."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from typing import Iterable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

from .configuracao import ConfiguracaoColecao, ConfiguracaoDatabricks
from .extracao import DocumentoExtraido

_IDENTIFICADOR_SQL = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ESQUEMA_ENTRADA = StructType(
    [
        StructField("_source_id", StringType(), nullable=False),
        StructField("_raw_document", StringType(), nullable=False),
    ]
)


class ErroCargaBronze(ValueError):
    """Indica lote ou destino incompatível com a escrita Bronze."""


@dataclass(frozen=True)
class ResultadoCargaBronze:
    """Contagem de documentos novos e já presentes no destino."""

    qtd_gravada: int
    qtd_ja_existente: int


class CarregadorBronze:
    """Cria tabelas Delta e insere apenas `_source_id` ainda inexistente."""

    def __init__(
        self,
        spark: SparkSession,
        configuracao: ConfiguracaoDatabricks,
        identificador_execucao: str,
        caminho_origem: str,
    ) -> None:
        self._spark = spark
        self._configuracao = configuracao
        self._identificador_execucao = identificador_execucao
        self._caminho_origem = caminho_origem

    def nome_tabela(self, destino: str) -> str:
        """Monta o nome totalmente qualificado após validar identificadores."""

        catalogo = _validar_identificador(self._configuracao.catalogo)
        esquema = _validar_identificador(self._configuracao.esquema_bronze)
        tabela = _validar_identificador(destino)
        return f"`{catalogo}`.`{esquema}`.`{tabela}`"

    def carregar_lote(
        self,
        configuracao_colecao: ConfiguracaoColecao,
        documentos: Iterable[DocumentoExtraido],
    ) -> ResultadoCargaBronze:
        """Insere um lote e informa quantas chaves eram novas ou existentes."""

        linhas = [
            (documento.identificador_origem, documento.documento_bruto)
            for documento in documentos
        ]
        if not linhas:
            return ResultadoCargaBronze(qtd_gravada=0, qtd_ja_existente=0)

        frequencias = Counter(identificador for identificador, _ in linhas)
        duplicados = sorted(
            identificador
            for identificador, quantidade in frequencias.items()
            if quantidade > 1
        )
        if duplicados:
            amostra = ", ".join(duplicados[:5])
            raise ErroCargaBronze(
                f"Lote contém _source_id duplicado ({len(duplicados)} chaves): {amostra}"
            )

        nome_tabela = self.nome_tabela(configuracao_colecao.destino)
        nome_tabela_catalogo = ".".join(
            (
                _validar_identificador(self._configuracao.catalogo),
                _validar_identificador(self._configuracao.esquema_bronze),
                _validar_identificador(configuracao_colecao.destino),
            )
        )
        nome_esquema = (
            f"`{_validar_identificador(self._configuracao.catalogo)}`."
            f"`{_validar_identificador(self._configuracao.esquema_bronze)}`"
        )
        self._spark.sql(f"CREATE SCHEMA IF NOT EXISTS {nome_esquema}")

        lote = self._spark.createDataFrame(linhas, schema=_ESQUEMA_ENTRADA)
        lote = (
            lote.withColumn("_ingestion_id", F.lit(self._identificador_execucao))
            .withColumn("_ingestion_timestamp", F.current_timestamp())
            .withColumn("_source_path", F.lit(self._caminho_origem))
            .withColumn("_load_type", F.lit(configuracao_colecao.modo_carga))
            .withColumn("_ingestion_date", F.to_date(F.current_timestamp()))
            .coalesce(configuracao_colecao.particoes_saida)
        )

        if not self._spark.catalog.tableExists(nome_tabela_catalogo):
            (
                lote.write.format("delta")
                .mode("append")
                .partitionBy("_ingestion_date")
                .saveAsTable(nome_tabela)
            )
            return ResultadoCargaBronze(qtd_gravada=len(linhas), qtd_ja_existente=0)

        tabela_delta = DeltaTable.forName(self._spark, nome_tabela)
        chaves_existentes = tabela_delta.toDF().select("_source_id")
        qtd_novas = (
            lote.select("_source_id")
            .join(chaves_existentes, on="_source_id", how="left_anti")
            .count()
        )

        (
            tabela_delta.alias("bronze")
            .merge(lote.alias("lote"), "bronze._source_id = lote._source_id")
            .whenNotMatchedInsertAll()
            .execute()
        )
        return ResultadoCargaBronze(
            qtd_gravada=qtd_novas,
            qtd_ja_existente=len(linhas) - qtd_novas,
        )


def _validar_identificador(valor: str) -> str:
    if not _IDENTIFICADOR_SQL.fullmatch(valor):
        raise ErroCargaBronze(f"Identificador SQL inválido: {valor!r}")
    return valor
