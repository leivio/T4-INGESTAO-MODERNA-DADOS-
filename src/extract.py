
"""Extração paginada com PyMongo: staging incremental em arquivo JSONL."""

import base64
import hashlib
import json
import os
import time
from datetime import datetime

from bson import BSON, json_util
from bson.objectid import ObjectId
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    CursorNotFound
)

from .core import content_hash, query_for, watermark_iso


def validate_document(doc, contract):
    """Valida os campos obrigatórios e opcionais do Data Contract."""

    validators = {
        "id": lambda v: isinstance(v, ObjectId) or (
            isinstance(v, str) and bool(v.strip())
        ),
        "string": lambda v: isinstance(v, str),
        "integer": lambda v: (
            isinstance(v, int) and not isinstance(v, bool)
        ),
        "datetime": lambda v: isinstance(v, datetime),
        "array": lambda v: isinstance(v, list),
        "object": lambda v: isinstance(v, dict)
    }

    violations = []

    # Campos obrigatórios
    for field, expected in contract["required"].items():
        value = doc.get(field)

        if value is None or not validators[expected](value):
            violations.append(field)

    # Campos opcionais
    for field, expected in contract["optional"].items():
        value = doc.get(field)

        if value is not None and not validators[expected](value):
            violations.append(field)

    return violations


def encode_document(doc, field=None):
    """Serializa o documento preservando os tipos BSON."""

    oid = doc.get("_id")

    source_id = (
        str(oid)
        if isinstance(oid, ObjectId)
        else json_util.dumps(
            oid,
            json_options=json_util.CANONICAL_JSON_OPTIONS,
            sort_keys=True
        )
        if oid is not None
        else None
    )

    wm = watermark_iso(doc.get(field)) if field else None

    reason = (
        "watermark ausente ou inválida"
        if field and wm is None
        else None
    )

    rescue = None

    try:
        body = json_util.dumps(
            doc,
            json_options=json_util.CANONICAL_JSON_OPTIONS,
            ensure_ascii=True,
            separators=(",", ":")
        )

        digest = content_hash(body)

    except (TypeError, ValueError, OverflowError):
        # Se nem BSON for serializável, falhar explicitamente.
        # Jamais ignorar documentos.
        raw = BSON.encode(doc)

        rescue = base64.b64encode(raw).decode("ascii")
        digest = hashlib.sha256(raw).hexdigest()

        body = None
        reason = "falha na serialização Extended JSON"

    return {
        "_source_id": source_id,
        "body": body,
        "_record_hash": digest,
        "_source_watermark": wm,
        "_rescue_bson_base64": rescue,
        "_quarantine_reason": reason
    }


def extract(collection, spec, cfg, run_id, initial):
    """Extrai documentos, valida o contrato e materializa o staging."""

    field = (
        spec["campo_watermark"]
        if spec["modo_carga"] == "incremental"
        else None
    )

    query = query_for(
        spec["modo_carga"],
        field,
        initial
    )

    projection = spec.get("projection") or None

    folder = (
        f'{cfg["staging_volume"]}/{run_id}/{spec["collection"]}'
    )

    os.makedirs(folder, exist_ok=True)

    for attempt in range(1, cfg["max_attempts"] + 1):
        path = f"{folder}/attempt_{attempt}.jsonl"

        n, max_wm = 0, initial
        contract_violations = 0

        try:
            expected = collection.count_documents(query)
            source_total = collection.count_documents({})

            with open(path, "w", encoding="utf-8") as out:

                with collection.find(
                    query,
                    projection=projection,
                    batch_size=cfg["batch_size"]
                ) as cursor:

                    for doc in cursor:

                        # Validação automática do Data Contract
                        violations = validate_document(
                            doc,
                            spec["contract"]
                        )

                        row = encode_document(doc, field)

                        if violations:
                            contract_violations += 1

                            reason = (
                                "Data Contract: "
                                + ", ".join(violations)
                            )

                            if row["_quarantine_reason"]:
                                reason = (
                                    row["_quarantine_reason"]
                                    + "; "
                                    + reason
                                )

                            row["_quarantine_reason"] = reason

                        # Preserva o documento no staging.
                        out.write(
                            json.dumps(
                                row,
                                ensure_ascii=True
                            ) + "\n"
                        )

                        n += 1

                        # Atualização da watermark candidata.
                        wm = row["_source_watermark"]

                        if wm is not None and (
                            max_wm is None or wm > max_wm
                        ):
                            max_wm = wm

            return {
                "path": path,
                "read": n,
                "expected": expected,
                "source_total": source_total,
                "watermark": max_wm,
                "attempts": attempt,
                "contract_violations": contract_violations
            }

        except (
            AutoReconnect,
            ConnectionFailure,
            CursorNotFound
        ):
            # Reinicia toda a extração antes de qualquer MERGE.
            # Arquivo incompleto não é utilizado.

            if attempt == cfg["max_attempts"]:
                raise

            time.sleep(min(2 ** (attempt - 1), 10))

    raise RuntimeError("Extração não concluída")
