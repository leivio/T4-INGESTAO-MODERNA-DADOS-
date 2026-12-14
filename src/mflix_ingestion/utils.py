"""Funções puras (sem Spark) usadas por todo o pipeline. Testadas em tests/test_utils.py."""

from __future__ import annotations

import datetime as dt
import json
import logging
import re
import time
import uuid
from typing import Any, Callable, Iterable, Optional, Tuple, Type, TypeVar

log = logging.getLogger("mflix_ingestion")

T = TypeVar("T")

# Formato fixo do watermark de datas. Largura fixa => a ordem alfabética da string
# é igual à ordem cronológica, então dá para comparar e guardar como texto.
WATERMARK_DATE_FORMAT = "%Y-%m-%dT%H:%M:%S.%f"

TIPOS_WATERMARK = ("date", "string")

# <collection>_<yyyymmddTHHMMSS>_<ingestion_id>_<full|incremental>_part<NNNN>.jsonl
LANDING_FILE_REGEX = (
    r"^(?P<collection>[a-z0-9_]+?)_(?P<ts>\d{8}T\d{6})_(?P<ingestion_id>[0-9a-f-]{36})"
    r"_(?P<load_type>full|incremental)_part(?P<part>\d{4})\.jsonl$"
)
_LANDING_FILE_RE = re.compile(LANDING_FILE_REGEX)

# Mesma regra sem grupos nomeados (sintaxe que o regexp_extract do Spark/Java aceita).
# Grupos: 1=collection, 2=timestamp, 3=ingestion_id, 4=load_type, 5=parte
LANDING_FILE_REGEX_SPARK = (
    r"^([a-z0-9_]+?)_(\d{8}T\d{6})_([0-9a-f-]{36})_(full|incremental)_part(\d{4})\.jsonl$"
)


# --------------------------------------------------------------------------- ids e tempo
def new_ingestion_id() -> str:
    """UUID da execução (R4: _ingestion_id)."""
    return str(uuid.uuid4())


def utc_now() -> dt.datetime:
    """Agora em UTC, sem fuso (mesmo padrão que o pymongo devolve por padrão)."""
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


# --------------------------------------------------------------------------- serialização
def encode_bson(o: Any) -> Any:
    """Converte tipos BSON que o json não conhece (mesma ideia do MongoReader._encode do professor)."""
    try:
        import bson  # vem com o pymongo

        if isinstance(o, bson.ObjectId):
            return str(o)
        if isinstance(o, bson.Decimal128):
            return str(o)
    except ImportError:  # pragma: no cover - pymongo sempre instalado no pipeline
        pass
    if isinstance(o, (dt.datetime, dt.date)):
        return o.isoformat()
    if isinstance(o, bytes):
        return o.hex()
    return str(o)


def doc_to_json(doc: dict) -> str:
    """Documento -> uma linha JSON, preservando a ordem e os nomes dos campos da origem."""
    return json.dumps(doc, default=encode_bson, ensure_ascii=False)


# --------------------------------------------------------------------------- watermark
def watermark_to_str(value: Any, tipo: str) -> Optional[str]:
    """Valor nativo do documento -> string persistida na tabela de controle."""
    if value is None:
        return None
    if tipo == "date":
        if not isinstance(value, dt.datetime):
            raise TypeError(f"watermark do tipo date espera datetime, recebeu {type(value).__name__}")
        if value.tzinfo is not None:
            value = value.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return value.strftime(WATERMARK_DATE_FORMAT)
    if tipo == "string":
        return str(value)
    raise ValueError(f"tipo de watermark inválido: {tipo!r} (use {TIPOS_WATERMARK})")


def watermark_from_str(value: Optional[str], tipo: str) -> Any:
    """String persistida -> valor nativo para montar o filtro na origem."""
    if value is None:
        return None
    if tipo == "date":
        return dt.datetime.strptime(value, WATERMARK_DATE_FORMAT)
    if tipo == "string":
        return value
    raise ValueError(f"tipo de watermark inválido: {tipo!r} (use {TIPOS_WATERMARK})")


def build_incremental_filter(campo: Optional[str], watermark: Optional[str], tipo: Optional[str]) -> dict:
    """Filtro do MongoDB para a carga incremental.

    Usa $gt (estritamente maior): rodar de novo sem dados novos lê 0 documentos
    (Execução 2 do SEND_WORK). A deduplicação por hash na Bronze cobre o caso raro
    de um documento novo chegar com exatamente o mesmo valor do watermark.
    """
    if not campo or watermark is None:
        return {}
    return {campo: {"$gt": watermark_from_str(watermark, tipo)}}


def max_watermark(atual: Any, candidato: Any) -> Any:
    """Maior valor entre dois candidatos de watermark, ignorando nulos e tipos incompatíveis."""
    if candidato is None:
        return atual
    if atual is None:
        return candidato
    try:
        return candidato if candidato > atual else atual
    except TypeError:
        return atual


# --------------------------------------------------------------------------- arquivos da landing
def landing_file_name(collection: str, ts: dt.datetime, ingestion_id: str, load_type: str, part: int) -> str:
    return f"{collection}_{ts:%Y%m%dT%H%M%S}_{ingestion_id}_{load_type}_part{part:04d}.jsonl"


def parse_landing_file_name(name: str) -> Optional[dict]:
    m = _LANDING_FILE_RE.match(name)
    return m.groupdict() if m else None


# --------------------------------------------------------------------------- retry com backoff
def with_retry(
    fn: Callable[[], T],
    retryable: Tuple[Type[BaseException], ...],
    max_retries: int = 3,
    backoff_base_seg: float = 2.0,
    on_retry: Optional[Callable[[int, BaseException], None]] = None,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Executa fn; em falha de rede repete com espera exponencial (2s, 4s, 8s...).

    Só repete exceções da lista `retryable` (ex.: AutoReconnect). Erros de lógica sobem na hora.
    """
    tentativa = 0
    while True:
        try:
            return fn()
        except retryable as exc:  # type: ignore[misc]
            tentativa += 1
            if tentativa > max_retries:
                raise
            if on_retry:
                on_retry(tentativa, exc)
            sleep(backoff_base_seg ** tentativa)


def chunked(iterable: Iterable[T], size: int) -> Iterable[list]:
    lote: list = []
    for item in iterable:
        lote.append(item)
        if len(lote) >= size:
            yield lote
            lote = []
    if lote:
        yield lote
