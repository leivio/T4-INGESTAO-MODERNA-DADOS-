"""Helpers genéricos: tempo UTC, run id, serialização BSON e retry com backoff (R2)."""
from __future__ import annotations

import base64
import datetime as dt
import functools
import json
import logging
import random
import time
import uuid
from typing import Any, Callable

log = logging.getLogger("mflix_ingestion")


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def new_run_id() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------- BSON
def bson_default(o: Any) -> Any:
    """Converte tipos BSON não-JSON preservando o valor (sem perda silenciosa).

    - ObjectId      -> hex string (24 chars)
    - datetime      -> ISO-8601 UTC (ex.: 2012-03-26T23:20:16+00:00)
    - Decimal128    -> string (preserva precisão)
    - bytes/Binary  -> base64
    - Timestamp     -> ISO-8601 do instante
    - demais        -> str(o)
    """
    try:  # import tardio: utils é usado também em testes sem pymongo
        from bson import Binary, Decimal128, ObjectId, Timestamp
        from bson.regex import Regex
    except ImportError:  # pragma: no cover
        Binary = Decimal128 = ObjectId = Timestamp = Regex = ()  # type: ignore

    if ObjectId and isinstance(o, ObjectId):
        return str(o)
    if isinstance(o, dt.datetime):
        if o.tzinfo is None:
            o = o.replace(tzinfo=dt.timezone.utc)
        return o.astimezone(dt.timezone.utc).isoformat()
    if isinstance(o, dt.date):
        return o.isoformat()
    if Decimal128 and isinstance(o, Decimal128):
        return str(o)
    if Timestamp and isinstance(o, Timestamp):
        return bson_default(o.as_datetime())
    if Regex and isinstance(o, Regex):
        return o.pattern
    if isinstance(o, (bytes, bytearray)) or (Binary and isinstance(o, Binary)):
        return base64.b64encode(bytes(o)).decode("ascii")
    return str(o)


def to_json_line(doc: dict) -> str:
    """Documento -> 1 linha JSON (JSONL). Mantém nomes e aninhamento originais."""
    return json.dumps(doc, default=bson_default, ensure_ascii=False, separators=(",", ":"))


# -------------------------------------------------------------------- retry
def backoff_delay(attempt: int, base: float, max_delay: float, jitter: bool = True) -> float:
    """Backoff exponencial: base * 2^(attempt-1), limitado a max_delay, com jitter."""
    delay = min(float(max_delay), float(base) * (2 ** max(attempt - 1, 0)))
    return delay * random.uniform(0.5, 1.0) if jitter else delay


def retry(exceptions: tuple[type[BaseException], ...], max_attempts: int = 5,
          base: float = 2.0, max_delay: float = 60.0,
          sleep: Callable[[float], None] = time.sleep) -> Callable:
    """Decorator de retry com backoff exponencial apenas para erros transitórios."""

    def decorator(fn: Callable) -> Callable:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            attempt = 1
            while True:
                try:
                    return fn(*args, **kwargs)
                except exceptions as exc:
                    if attempt >= max_attempts:
                        log.error("%s falhou após %d tentativas: %s", fn.__name__, attempt, exc)
                        raise
                    delay = backoff_delay(attempt, base, max_delay)
                    log.warning("%s falhou (tentativa %d/%d): %s. Retry em %.1fs",
                                fn.__name__, attempt, max_attempts, exc, delay)
                    sleep(delay)
                    attempt += 1

        return wrapper

    return decorator


def truncate(msg: str | None, limit: int = 2000) -> str | None:
    if msg is None:
        return None
    return msg if len(msg) <= limit else msg[: limit - 3] + "..."
