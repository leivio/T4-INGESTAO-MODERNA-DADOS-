"""EXTRACT (R1, R2): leitura da origem MongoDB.

Técnicas de R2 implementadas:
- Paginação por keyset em `_id` (sort _id + $gt do último _id): cada página é uma
  query curta e independente -> permite retry sem perder posição e nunca usa list(cursor).
- Projection/pushdown: `params.projection` vai direto na query.
- Reuso de conexão: um único MongoClient (pool) por instância.
- Retry com backoff exponencial em falhas de rede/timeouts.
- Memória limitada: no máximo `batch_size` documentos em memória por vez
  (embedded_movies usa batch menor por causa dos embeddings).
"""
import datetime
import json
import time
from typing import Any, Callable, Iterator, Optional

import bson
from pymongo import ASCENDING, MongoClient
from pymongo.errors import AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError

from .config import CollectionParams

RETRYABLE = (AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError)


def encode_value(o: Any) -> Any:
    """Serialização JSON de tipos BSON, preservando o dado (usado ao gravar a landing)."""
    if isinstance(o, bson.ObjectId):
        return str(o)
    if isinstance(o, datetime.datetime):
        return o.isoformat()
    if isinstance(o, datetime.date):
        return o.isoformat()
    if isinstance(o, bson.Decimal128):
        return str(o)
    if isinstance(o, bytes):
        return o.hex()
    return str(o)


def doc_to_json(doc: dict) -> str:
    return json.dumps(doc, default=encode_value, ensure_ascii=False)


def parse_watermark(value: Optional[Any], tipo: str = "datetime") -> Optional[Any]:
    """Watermark persistida (texto) -> tipo comparável na origem.

    - datetime: string ISO -> datetime (campos BSON Date, ex.: comments.date)
    - string:   mantida como texto (ex.: movies.lastupdated, texto
                'YYYY-MM-DD HH:MM:SS[.fffffffff]'). Formato de largura fixa e ordem
                cronológica == ordem lexicográfica, então $gt/sort em string funcionam.
    """
    if value is None:
        return None
    if tipo == "string":
        return str(value)
    if isinstance(value, datetime.datetime):
        return value
    return datetime.datetime.fromisoformat(str(value))


def format_watermark(value: Optional[Any]) -> Optional[str]:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


class MongoExtractor:
    def __init__(self, uri: str, resources_cfg: dict):
        self.cfg = resources_cfg
        self.client = MongoClient(
            uri,
            serverSelectionTimeoutMS=15_000,
            socketTimeoutMS=300_000,
            maxPoolSize=10,
            appName="ingestao-mflix",
        )

    # ---------- retry ----------
    def _with_retry(self, fn: Callable[[], Any]) -> Any:
        retries = self.cfg.get("max_retries", 5)
        base = self.cfg.get("backoff_seconds", 2)
        for attempt in range(retries + 1):
            try:
                return fn()
            except RETRYABLE:
                if attempt == retries:
                    raise
                time.sleep(base * (2 ** attempt))

    # ---------- filtro ----------
    @staticmethod
    def build_filter(params: CollectionParams, watermark: Optional[Any]) -> dict:
        """full -> {} ; incremental -> {campo: {$gt: watermark}} (sem watermark = carga inicial)."""
        wm = parse_watermark(watermark, params.tipo_watermark)
        if params.modo_carga == "incremental" and wm is not None:
            return {params.campo_watermark: {"$gt": wm}}
        return {}

    def _coll(self, params: CollectionParams):
        return self.client[params.database][params.collection]

    # ---------- API ----------
    def read_batches(self, params: CollectionParams, watermark: Optional[Any]) -> Iterator[list[dict]]:
        """Gera lotes de documentos (paginação por _id). Coleção vazia -> não gera lotes."""
        base_filter = self.build_filter(params, watermark)
        size = params.batch_size or self.cfg.get("batch_size", 5000)
        projection = params.projection if self.cfg.get("use_projection", True) else None
        coll = self._coll(params)
        last_id = None

        while True:
            flt = dict(base_filter)
            if last_id is not None:
                flt["_id"] = {"$gt": last_id}

            batch = self._with_retry(
                lambda: list(
                    coll.find(flt, projection).sort("_id", ASCENDING).limit(size)
                )
            )  # list() é seguro: limitado a `size` documentos
            if not batch:
                return
            yield batch
            last_id = batch[-1]["_id"]
            if len(batch) < size:
                return

    def count_source(self, params: CollectionParams, watermark: Optional[Any]) -> int:
        """Contagem na origem com o mesmo filtro da extração (reconciliação R8)."""
        flt = self.build_filter(params, watermark)
        return self._with_retry(lambda: self._coll(params).count_documents(flt))

    def max_watermark(self, params: CollectionParams, watermark: Optional[Any] = None) -> Optional[Any]:
        """Maior valor do campo de watermark entre os registros a carregar (None se não houver)."""
        if params.modo_carga != "incremental":
            return None
        flt = self.build_filter(params, watermark)
        field = params.campo_watermark

        def _q():
            doc = next(
                self._coll(params)
                .find(flt, {field: 1})
                .sort(field, -1)
                .limit(1),
                None,
            )
            return doc.get(field) if doc else None

        return self._with_retry(_q)

    def close(self):
        self.client.close()
