"""Extração paginada do MongoDB com conexão reutilizada e retentativa."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any, TypeVar

from bson import json_util
from pymongo import ASCENDING, MongoClient
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    ExecutionTimeout,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)

from .configuracao import ConfiguracaoColecao

T = TypeVar("T")
ERROS_TRANSITORIOS = (
    AutoReconnect,
    ConnectionFailure,
    ExecutionTimeout,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)


@dataclass(frozen=True)
class DocumentoExtraido:
    """Documento serializado e metadados necessários à carga Bronze."""

    identificador_origem: str
    documento_bruto: str
    valor_watermark: Any | None


@dataclass(frozen=True)
class DocumentoInvalido:
    """Documento que não pôde ser serializado sem perda."""

    identificador_origem: str | None
    conteudo_recuperado: str
    mensagem_erro: str


@dataclass(frozen=True)
class LoteExtracao:
    """Resultado limitado de uma consulta à origem."""

    documentos: tuple[DocumentoExtraido, ...]
    invalidos: tuple[DocumentoInvalido, ...]


def construir_filtro(
    configuracao: ConfiguracaoColecao,
    watermark_inicial: Any | None = None,
    ultimo_identificador: Any | None = None,
) -> dict[str, Any]:
    """Monta o filtro full/incremental e a paginação por `_id`."""

    condicoes: list[dict[str, Any]] = []
    if configuracao.modo_carga == "incremental" and watermark_inicial is not None:
        campo_watermark = configuracao.campo_watermark
        if not campo_watermark:
            raise ValueError("Carga incremental sem campo de watermark")
        condicoes.append({campo_watermark: {"$gt": watermark_inicial}})
    if ultimo_identificador is not None:
        condicoes.append({"_id": {"$gt": ultimo_identificador}})

    if not condicoes:
        return {}
    if len(condicoes) == 1:
        return condicoes[0]
    return {"$and": condicoes}


def serializar_documento(
    documento: Mapping[str, Any], campo_watermark: str | None
) -> DocumentoExtraido:
    """Preserva o BSON como Extended JSON canônico."""

    identificador = documento.get("_id")
    if identificador is None:
        raise ValueError("Documento sem _id")

    return DocumentoExtraido(
        identificador_origem=str(identificador),
        documento_bruto=json_util.dumps(
            documento,
            json_options=json_util.CANONICAL_JSON_OPTIONS,
        ),
        valor_watermark=documento.get(campo_watermark) if campo_watermark else None,
    )


class ExtratorMongo:
    """Extrai todas as coleções com um único `MongoClient` por execução."""

    def __init__(
        self,
        uri: str,
        banco_dados: str,
        tentativas: int = 3,
        atraso_inicial_segundos: float = 2.0,
        fabrica_cliente: Callable[..., MongoClient] = MongoClient,
        espera: Callable[[float], None] = time.sleep,
    ) -> None:
        self._tentativas = tentativas
        self._atraso_inicial = atraso_inicial_segundos
        self._espera = espera
        self._cliente = fabrica_cliente(
            uri,
            retryReads=True,
            tz_aware=True,
        )
        self._banco = self._cliente[banco_dados]

    def __enter__(self) -> ExtratorMongo:
        return self

    def __exit__(self, *_: object) -> None:
        self.fechar()

    def verificar_conexao(self) -> None:
        """Falha cedo quando o cluster não está acessível."""

        self._executar_com_retentativa(lambda: self._cliente.admin.command("ping"))

    def fechar(self) -> None:
        """Libera conexões e cursores mantidos pelo driver."""

        self._cliente.close()

    def contar_documentos(
        self,
        configuracao: ConfiguracaoColecao,
        watermark_inicial: Any | None = None,
    ) -> int:
        """Conta na origem usando o mesmo filtro da extração."""

        colecao = self._banco[configuracao.colecao]
        filtro = construir_filtro(configuracao, watermark_inicial)
        return self._executar_com_retentativa(
            lambda: colecao.count_documents(filtro)
        )

    def extrair_lotes(
        self,
        configuracao: ConfiguracaoColecao,
        watermark_inicial: Any | None = None,
    ) -> Iterator[LoteExtracao]:
        """Percorre a coleção sem materializá-la inteira em memória."""

        colecao = self._banco[configuracao.colecao]
        ultimo_identificador: Any | None = None

        while True:
            filtro = construir_filtro(
                configuracao,
                watermark_inicial=watermark_inicial,
                ultimo_identificador=ultimo_identificador,
            )
            documentos_bson = self._executar_com_retentativa(
                lambda: self._buscar_lote(
                    colecao=colecao,
                    filtro=filtro,
                    projecao=configuracao.projecao,
                    tamanho_lote=configuracao.tamanho_lote,
                )
            )
            if not documentos_bson:
                return

            documentos: list[DocumentoExtraido] = []
            invalidos: list[DocumentoInvalido] = []
            for documento in documentos_bson:
                try:
                    documentos.append(
                        serializar_documento(
                            documento,
                            configuracao.campo_watermark,
                        )
                    )
                except Exception as erro:
                    invalidos.append(
                        DocumentoInvalido(
                            identificador_origem=(
                                str(documento.get("_id"))
                                if documento.get("_id") is not None
                                else None
                            ),
                            conteudo_recuperado=repr(documento),
                            mensagem_erro=str(erro),
                        )
                    )

            ultimo_identificador = documentos_bson[-1]["_id"]
            yield LoteExtracao(tuple(documentos), tuple(invalidos))

    @staticmethod
    def _buscar_lote(
        colecao: Any,
        filtro: Mapping[str, Any],
        projecao: Mapping[str, int] | None,
        tamanho_lote: int,
    ) -> list[Mapping[str, Any]]:
        cursor = (
            colecao.find(filtro, projecao)
            .sort("_id", ASCENDING)
            .limit(tamanho_lote)
            .batch_size(tamanho_lote)
        )
        documentos: list[Mapping[str, Any]] = []
        for documento in cursor:
            documentos.append(documento)
        return documentos

    def _executar_com_retentativa(self, operacao: Callable[[], T]) -> T:
        ultimo_erro: Exception | None = None
        for tentativa in range(1, self._tentativas + 1):
            try:
                return operacao()
            except ERROS_TRANSITORIOS as erro:
                ultimo_erro = erro
                if tentativa == self._tentativas:
                    break
                atraso = self._atraso_inicial * (2 ** (tentativa - 1))
                self._espera(atraso)

        assert ultimo_erro is not None
        raise ultimo_erro
