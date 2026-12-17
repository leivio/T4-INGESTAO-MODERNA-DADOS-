"""Extração de documentos BSON sem materializar a coleção em memória."""

import json
import time
from datetime import datetime, timezone
from pathlib import Path

from bson import json_util
from pymongo.errors import AutoReconnect


def extract(client, parameters, ingestion_id, landing_path, filtro=None, watermark_inicial=None):
    collection = client[parameters["database"]][parameters["collection"]]
    field = parameters["campo_watermark"]
    initial = datetime.fromisoformat(watermark_inicial) if watermark_inicial else None
    name = f"{parameters['collection']}_{ingestion_id}"

    for attempt in range(1, 4):
        file_name = f"{name}.jsonl" if attempt == 1 else f"{name}_retry_{attempt - 1}.jsonl"
        path = Path(landing_path) / file_name
        try:
            count, final = _stream_batch(collection, path, filtro or {}, field, initial)
        except AutoReconnect:
            if attempt == 3:
                raise
            time.sleep(2 ** (attempt - 1))
        else:
            final = final.isoformat(timespec="milliseconds") if final is not None else None
            return str(path), count, final


def encode_document(document):
    options = json_util.CANONICAL_JSON_OPTIONS
    return {
        "_source_id": json_util.dumps(document.get("_id"), json_options=options),
        "raw_json": json_util.dumps(document, json_options=options, sort_keys=True),
    }


def _stream_batch(collection, path, filtro, field, initial):
    total = 0
    final = initial

    with path.open("w", encoding="utf-8") as stream:
        with collection.find(filtro).batch_size(1000) as cursor:
            for document in cursor:
                record = encode_document(document)
                stream.write(json.dumps(record) + "\n")
                total += 1

                value = document.get(field) if field else None
                if isinstance(value, datetime):
                    if value.tzinfo is None:
                        value = value.replace(tzinfo=timezone.utc)
                    value = value.astimezone(timezone.utc)
                    if final is None or value > final:
                        final = value

    return total, final
