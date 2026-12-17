"""Registro de execuções e persistência de watermarks em Delta Lake."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any

from bson import json_util
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from .configuracao import ConfiguracaoControle

_IDENTIFICADOR_SQL = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CAMPOS_LOG = [
    StructField("_ingestion_id", StringType(), nullable=False),
    StructField("collection", StringType(), nullable=False),
    StructField("load_type", StringType(), nullable=False),
    StructField("watermark_inicial", StringType(), nullable=True),
    StructField("watermark_final", StringType(), nullable=True),
    StructField("qtd_lida_origem", LongType(), nullable=False),
    StructField("qtd_gravada_destino", LongType(), nullable=False),
    StructField("qtd_ja_existente", LongType(), nullable=False),
    StructField("qtd_quarentena", LongType(), nullable=False),
    StructField("start_time", TimestampType(), nullable=False),
    StructField("end_time", TimestampType(), nullable=True),
    StructField("duracao_seg", DoubleType(), nullable=True),
    StructField("status", StringType(), nullable=False),
    StructField("mensagem_erro", StringType(), nullable=True),
]
_ESQUEMA_LOG = StructType(_CAMPOS_LOG)


class ControleIngestao:
    """Mantém o log da execução e consulta watermark de cargas bem-sucedidas."""

    def __init__(self, spark: SparkSession, configuracao: ConfiguracaoControle) -> None:
        self._spark = spark
        self._catalogo, self._esquema, self._tabela = _separar_tabela(
            configuracao.tabela
        )
        self._nome_tabela = (
            f"`{self._catalogo}`.`{self._esquema}`.`{self._tabela}`"
        )
        self._nome_tabela_catalogo = (
            f"{self._catalogo}.{self._esquema}.{self._tabela}"
        )

    def obter_watermark(self, colecao: str) -> Any | None:
        """Lê a watermark da execução SUCCESS mais recente da coleção."""

        if not self._spark.catalog.tableExists(self._nome_tabela_catalogo):
            return None

        tabela = self._spark.table(self._nome_tabela)
        registro = (
            tabela.where(
                (F.col("collection") == colecao)
                & (F.col("status") == "SUCCESS")
                & F.col("watermark_final").isNotNull()
            )
            .orderBy(F.col("end_time").desc())
            .select("watermark_final")
            .first()
        )
        if registro is None:
            return None
        return json_util.loads(registro["watermark_final"])

    def iniciar_execucao(
        self,
        identificador_execucao: str,
        colecao: str,
        modo_carga: str,
        watermark_inicial: Any | None,
    ) -> datetime:
        """Grava imediatamente uma linha PARTIAL para deixar falhas auditáveis."""

        inicio = datetime.now(timezone.utc)
        linha = self._linha_log(
            identificador_execucao=identificador_execucao,
            colecao=colecao,
            modo_carga=modo_carga,
            watermark_inicial=watermark_inicial,
            watermark_final=None,
            qtd_lida_origem=0,
            qtd_gravada_destino=0,
            qtd_ja_existente=0,
            qtd_quarentena=0,
            inicio=inicio,
            fim=None,
            status="PARTIAL",
            mensagem_erro="Execução em andamento",
        )

        self._spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS `{self._catalogo}`.`{self._esquema}`"
        )
        dados = self._spark.createDataFrame([linha], schema=_ESQUEMA_LOG)
        if not self._spark.catalog.tableExists(self._nome_tabela_catalogo):
            dados.write.format("delta").mode("append").saveAsTable(self._nome_tabela)
        else:
            DeltaTable.forName(self._spark, self._nome_tabela).alias("log") \
                .merge(
                    dados.alias("novo"),
                    "log._ingestion_id = novo._ingestion_id "
                    "AND log.collection = novo.collection",
                ) \
                .whenNotMatchedInsertAll() \
                .execute()
        return inicio

    def finalizar_execucao(
        self,
        *,
        identificador_execucao: str,
        colecao: str,
        modo_carga: str,
        watermark_inicial: Any | None,
        watermark_final: Any | None,
        qtd_lida_origem: int,
        qtd_gravada_destino: int,
        qtd_ja_existente: int,
        qtd_quarentena: int,
        inicio: datetime,
        status: str,
        mensagem_erro: str | None = None,
    ) -> None:
        """Atualiza o log; somente SUCCESS pode avançar a watermark consultada."""

        if status not in {"SUCCESS", "FAILED", "PARTIAL"}:
            raise ValueError(f"Status de execução inválido: {status}")
        fim = datetime.now(timezone.utc)
        linha = self._linha_log(
            identificador_execucao=identificador_execucao,
            colecao=colecao,
            modo_carga=modo_carga,
            watermark_inicial=watermark_inicial,
            watermark_final=watermark_final if status == "SUCCESS" else None,
            qtd_lida_origem=qtd_lida_origem,
            qtd_gravada_destino=qtd_gravada_destino,
            qtd_ja_existente=qtd_ja_existente,
            qtd_quarentena=qtd_quarentena,
            inicio=inicio,
            fim=fim,
            status=status,
            mensagem_erro=mensagem_erro,
        )
        dados = self._spark.createDataFrame([linha], schema=_ESQUEMA_LOG)
        alvo = DeltaTable.forName(self._spark, self._nome_tabela)
        (
            alvo.alias("log")
            .merge(
                dados.alias("novo"),
                "log._ingestion_id = novo._ingestion_id "
                "AND log.collection = novo.collection",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    @staticmethod
    def _linha_log(
        *,
        identificador_execucao: str,
        colecao: str,
        modo_carga: str,
        watermark_inicial: Any | None,
        watermark_final: Any | None,
        qtd_lida_origem: int,
        qtd_gravada_destino: int,
        qtd_ja_existente: int,
        qtd_quarentena: int,
        inicio: datetime,
        fim: datetime | None,
        status: str,
        mensagem_erro: str | None,
    ) -> dict[str, Any]:
        return {
            "_ingestion_id": identificador_execucao,
            "collection": colecao,
            "load_type": modo_carga,
            "watermark_inicial": _serializar_watermark(watermark_inicial),
            "watermark_final": _serializar_watermark(watermark_final),
            "qtd_lida_origem": qtd_lida_origem,
            "qtd_gravada_destino": qtd_gravada_destino,
            "qtd_ja_existente": qtd_ja_existente,
            "qtd_quarentena": qtd_quarentena,
            "start_time": inicio,
            "end_time": fim,
            "duracao_seg": (
                (fim - inicio).total_seconds() if fim is not None else None
            ),
            "status": status,
            "mensagem_erro": mensagem_erro,
        }


def _serializar_watermark(valor: Any | None) -> str | None:
    if valor is None:
        return None
    return json_util.dumps(valor, json_options=json_util.CANONICAL_JSON_OPTIONS)


def _separar_tabela(nome: str) -> tuple[str, str, str]:
    partes = nome.split(".")
    if len(partes) != 3:
        raise ValueError("A tabela de controle deve ser catalogo.esquema.tabela")
    normalizadas = tuple(_validar_identificador(parte.strip("`")) for parte in partes)
    return normalizadas  # type: ignore[return-value]


def _validar_identificador(valor: str) -> str:
    if not _IDENTIFICADOR_SQL.fullmatch(valor):
        raise ValueError(f"Identificador SQL inválido: {valor!r}")
    return valor
