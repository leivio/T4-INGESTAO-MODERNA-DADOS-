"""Testes unitários do extrator sem conexão com MongoDB."""

from datetime import datetime, timezone

from bson import ObjectId
from pymongo.errors import AutoReconnect

from ingestao.configuracao import ConfiguracaoColecao
from ingestao.extracao import ExtratorMongo, construir_filtro, serializar_documento


def _configuracao(modo_carga: str = "full") -> ConfiguracaoColecao:
    return ConfiguracaoColecao(
        colecao="comments",
        modo_carga=modo_carga,
        campo_watermark="date" if modo_carga == "incremental" else None,
        destino="comments",
        tamanho_lote=100,
        particoes_saida=1,
        projecao=None,
        habilitada=True,
    )


def test_filtro_full_sem_watermark() -> None:
    assert construir_filtro(_configuracao()) == {}


def test_filtro_incremental_com_paginacao() -> None:
    watermark = datetime(2026, 1, 1, tzinfo=timezone.utc)
    ultimo_id = ObjectId()

    filtro = construir_filtro(
        _configuracao("incremental"),
        watermark_inicial=watermark,
        ultimo_identificador=ultimo_id,
    )

    assert filtro == {
        "$and": [
            {"date": {"$gt": watermark}},
            {"_id": {"$gt": ultimo_id}},
        ]
    }


def test_serializa_bson_com_fidelidade() -> None:
    identificador = ObjectId()
    data = datetime(2026, 1, 1, tzinfo=timezone.utc)
    documento = {
        "_id": identificador,
        "date": data,
        "valores": [1, 2, 3],
        "aninhado": {"ativo": True},
    }

    resultado = serializar_documento(documento, "date")

    assert resultado.identificador_origem == str(identificador)
    assert resultado.valor_watermark == data
    assert '"$oid"' in resultado.documento_bruto
    assert '"$date"' in resultado.documento_bruto


def test_rejeita_documento_sem_identificador() -> None:
    try:
        serializar_documento({"texto": "sem id"}, None)
    except ValueError as erro:
        assert str(erro) == "Documento sem _id"
    else:
        raise AssertionError("Era esperado ValueError para documento sem _id")


def test_repete_operacao_transitoria_com_backoff() -> None:
    atrasos: list[float] = []
    cliente = _ClienteFalso()
    extrator = ExtratorMongo(
        uri="mongodb://exemplo",
        banco_dados="sample_mflix",
        tentativas=2,
        atraso_inicial_segundos=0.5,
        fabrica_cliente=lambda *_args, **_kwargs: cliente,
        espera=atrasos.append,
    )

    assert extrator.contar_documentos(_configuracao()) == 3
    assert atrasos == [0.5]


class _ColecaoFalsa:
    def __init__(self) -> None:
        self.chamadas = 0

    def count_documents(self, _filtro: object) -> int:
        self.chamadas += 1
        if self.chamadas == 1:
            raise AutoReconnect("falha transitória")
        return 3


class _BancoFalso:
    def __init__(self) -> None:
        self.colecao = _ColecaoFalsa()

    def __getitem__(self, _nome: str) -> _ColecaoFalsa:
        return self.colecao


class _ClienteFalso:
    def __init__(self) -> None:
        self.banco = _BancoFalso()
        self.admin = self

    def __getitem__(self, _nome: str) -> _BancoFalso:
        return self.banco

    def command(self, _comando: str) -> dict[str, int]:
        return {"ok": 1}

    def close(self) -> None:
        return None
