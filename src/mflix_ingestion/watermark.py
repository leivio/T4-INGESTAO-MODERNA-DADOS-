"""Watermark composta (valor do campo, _id) e montagem de filtros MongoDB (R3).

Por que composta?  Com `campo > watermark` documentos com o MESMO valor do campo
que chegarem depois seriam perdidos; com `campo >= watermark` a última linha é
relida em toda execução. Ordenando por (campo, _id) e filtrando
"estritamente depois da chave (v, id)" não há perda nem releitura.

A mesma função de filtro serve para RETOMAR a leitura após falha de rede
(R2 - retry): basta usar a chave do último documento gravado.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Watermark:
    value: Any = None      # datetime | str | number | None
    last_id: Any = None    # ObjectId | outro tipo de _id | None

    @property
    def is_empty(self) -> bool:
        return self.value is None and self.last_id is None


# ----------------------------------------------------------- serialização
def serialize_value(value: Any, tipo: str | None) -> str | None:
    if value is None:
        return None
    if tipo == "datetime" or isinstance(value, dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.timezone.utc)
        return value.astimezone(dt.timezone.utc).isoformat()
    return str(value)


def deserialize_value(text: str | None, tipo: str | None) -> Any:
    if text is None or text == "":
        return None
    if tipo == "datetime":
        value = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
        return value if value.tzinfo else value.replace(tzinfo=dt.timezone.utc)
    if tipo == "number":
        number = float(text)
        return int(number) if number.is_integer() else number
    return text


def serialize_id(_id: Any) -> str | None:
    return None if _id is None else str(_id)


def deserialize_id(text: str | None) -> Any:
    if text is None or text == "":
        return None
    try:
        from bson import ObjectId

        if ObjectId.is_valid(text) and len(text) == 24:
            return ObjectId(text)
    except ImportError:  # pragma: no cover
        pass
    return text


def from_log(value: str | None, last_id: str | None, tipo: str | None) -> Watermark:
    return Watermark(deserialize_value(value, tipo), deserialize_id(last_id))


# ---------------------------------------------------------------- filtros
def sort_spec(campo_watermark: str | None) -> list[tuple[str, int]]:
    """Ordem determinística de leitura (necessária para retomada e watermark)."""
    if campo_watermark:
        return [(campo_watermark, 1), ("_id", 1)]
    return [("_id", 1)]


def after_key_filter(campo: str | None, value: Any, last_id: Any) -> dict:
    """Filtro para documentos estritamente depois da chave (value, last_id)
    na ordem sort_spec(campo)."""
    if not campo:  # ordem só por _id
        return {} if last_id is None else {"_id": {"$gt": last_id}}
    if value is None and last_id is None:
        return {}
    if value is None:
        # null/ausente ordenam antes de qualquer valor: continua dentro do bloco
        # de nulos e depois todos os documentos com valor
        return {"$or": [
            {campo: {"$exists": True, "$ne": None}},
            {campo: None, "_id": {"$gt": last_id}},
        ]}
    if last_id is None:
        return {campo: {"$gt": value}}
    return {"$or": [
        {campo: {"$gt": value}},
        {campo: value, "_id": {"$gt": last_id}},
    ]}


def build_query(campo_watermark: str | None, start: Watermark | None = None,
                resume: Watermark | None = None) -> dict:
    """Combina o filtro da watermark persistida com o filtro de retomada."""
    clauses = []
    for wm in (start, resume):
        if wm is not None and not wm.is_empty:
            clause = after_key_filter(campo_watermark, wm.value, wm.last_id)
            if clause:
                clauses.append(clause)
    if not clauses:
        return {}
    return clauses[0] if len(clauses) == 1 else {"$and": clauses}


def max_value(current: Any, candidate: Any) -> Any:
    """Maior valor ignorando None (usado em full load com campo_watermark)."""
    if candidate is None:
        return current
    if current is None:
        return candidate
    try:
        return candidate if candidate > current else current
    except TypeError:  # tipos heterogêneos: mantém o atual
        return current
