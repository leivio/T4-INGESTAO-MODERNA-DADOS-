"""EXTRACT - leitura do MongoDB com boas práticas de recursos (R2).

- 1 MongoClient por execução (pool de conexões reutilizado entre coleções);
- cursor com batch_size (paginação no servidor) - nunca list(cursor);
- projection (pushdown) definida por coleção;
- ordenação determinística + retomada pela última chave lida após falha
  transitória de rede, com backoff exponencial (não relê o que já foi gravado).
"""
from __future__ import annotations

import time
from typing import Any, Callable, Iterator

from pymongo import MongoClient
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)

from .config import CollectionConfig
from .utils import backoff_delay, log, retry
from .watermark import Watermark, build_query, sort_spec

RETRYABLE_ERRORS = (AutoReconnect, ConnectionFailure, NetworkTimeout, ServerSelectionTimeoutError)


class MongoExtractor:
    def __init__(self, uri: str, conexao: dict | None = None, retry_cfg: dict | None = None,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        conexao = conexao or {}
        retry_cfg = retry_cfg or {}
        self.max_attempts = int(retry_cfg.get("max_tentativas", 5))
        self.backoff_base = float(retry_cfg.get("backoff_base_seg", 2))
        self.backoff_max = float(retry_cfg.get("backoff_max_seg", 60))
        self._sleep = sleep
        self._client = MongoClient(
            uri,
            maxPoolSize=int(conexao.get("max_pool_size", 10)),
            serverSelectionTimeoutMS=int(conexao.get("server_selection_timeout_ms", 15000)),
            connectTimeoutMS=int(conexao.get("connect_timeout_ms", 20000)),
            socketTimeoutMS=int(conexao.get("socket_timeout_ms", 300000)),
            appname=conexao.get("app_name", "mflix-ingestion"),
            retryReads=True,
            tz_aware=True,  # datetimes com timezone UTC explícito
        )
        self._retry = retry(RETRYABLE_ERRORS, self.max_attempts, self.backoff_base,
                            self.backoff_max, sleep=sleep)

    # ------------------------------------------------------------ lifecycle
    def __enter__(self) -> "MongoExtractor":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _collection(self, database: str, collection: str):
        return self._client[database][collection]

    # ------------------------------------------------------------- metadata
    def ping(self) -> None:
        self._retry(lambda: self._client.admin.command("ping"))()

    def list_collections(self, database: str) -> list[str]:
        return self._retry(lambda: sorted(self._client[database].list_collection_names()))()

    def count(self, database: str, collection: str, filtro: dict | None = None) -> int:
        return self._retry(
            lambda: self._collection(database, collection).count_documents(filtro or {})
        )()

    # ------------------------------------------------------------- leitura
    def iter_documents(self, cc: CollectionConfig, start: Watermark | None = None
                       ) -> Iterator[dict]:
        """Itera os documentos da coleção em streaming (lote a lote).

        Incremental: ordena por (campo_watermark, _id) e lê após `start`.
        Full:        ordena por _id (índice nativo) e lê tudo.
        Em erro transitório, reabre o cursor a partir da última chave entregue.
        """
        campo = cc.campo_watermark if cc.is_incremental else None
        sort = sort_spec(campo)
        coll = self._collection(cc.database, cc.collection)
        resume: Watermark | None = None
        failures = 0

        while True:
            query = build_query(campo, start if cc.is_incremental else None, resume)
            cursor = coll.find(
                filter=query,
                projection=cc.projection,
                sort=sort,
                batch_size=int(cc.batch_size),
                allow_disk_use=True,
            )
            try:
                for doc in cursor:
                    yield doc
                    resume = Watermark(doc.get(campo) if campo else None, doc.get("_id"))
                    failures = 0
                return
            except RETRYABLE_ERRORS as exc:
                failures += 1
                if failures >= self.max_attempts:
                    raise
                delay = backoff_delay(failures, self.backoff_base, self.backoff_max)
                log.warning("[%s] erro de rede na leitura (%s). Retomando após %s em %.1fs",
                            cc.collection, exc, resume, delay)
                self._sleep(delay)
            finally:
                cursor.close()

    def server_info(self) -> dict[str, Any]:
        info = self._retry(self._client.server_info)()
        return {"version": info.get("version")}
