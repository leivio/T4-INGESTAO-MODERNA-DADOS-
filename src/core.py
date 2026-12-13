
"""Helpers independentes de Spark e de credenciais."""

import hashlib
import json
import re
from datetime import datetime, timezone


def utc_now():
    return datetime.now(timezone.utc)


def watermark_iso(value):
    if not isinstance(value, datetime):
        return None

    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)

    return value.astimezone(timezone.utc).isoformat(
        timespec="milliseconds"
    )


def query_for(mode, field, initial):
    if mode == "full":
        return {}

    if mode != "incremental" or not field:
        raise ValueError("Modo ou campo de watermark inválido")

    if initial is None:
        return {}

    return {
        field: {
            "$gt": datetime.fromisoformat(initial)
        }
    }


def content_hash(body):
    # Normaliza ordem de chaves, mas mantém ordem de arrays
    # e tipos Extended JSON.
    normalized = json.dumps(
        json.loads(body),
        sort_keys=True,
        ensure_ascii=True,
        separators=(",", ":"),
        allow_nan=False
    )

    return hashlib.sha256(
        normalized.encode("utf-8")
    ).hexdigest()


def table_name(value):
    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}",
        value
    ):
        raise ValueError("Nome deve ser catalog.schema.table")

    return value


def validate_config(cfg):
    table_name(cfg["control_table"])

    if not re.fullmatch(
        r"/Volumes/[A-Za-z_][A-Za-z0-9_]*/[A-Za-z_][A-Za-z0-9_]*/[A-Za-z_][A-Za-z0-9_]*",
        cfg["staging_volume"]
    ):
        raise ValueError("staging_volume inválido")

    if not 1 <= cfg["batch_size"] <= 10000 or not 1 <= cfg["max_attempts"] <= 5:
        raise ValueError("Limites de extração inválidos")

    if cfg["max_divergence"] != 0:
        raise ValueError("Este projeto adota limiar zero")

    seen, targets = set(), set()

    allowed_types = {
        "id",
        "string",
        "integer",
        "datetime",
        "array",
        "object"
    }

    for c in cfg["collections"]:
        name = c["collection"]

        # Validação da coleção
        if not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*", name
        ) or name in seen:
            raise ValueError("Coleção inválida ou repetida")

        seen.add(name)

        # Validação do destino
        target = table_name(c["destino"])

        if target in targets or target == cfg["control_table"]:
            raise ValueError("Destino repetido")

        targets.add(target)

        # Validação do modo de carga
        if c["modo_carga"] not in {"full", "incremental"}:
            raise ValueError("Modo inválido")

        if c["modo_carga"] == "incremental" and not c["campo_watermark"]:
            raise ValueError("Watermark obrigatória")

        # Validação das partições
        if not 1 <= c["partitions"] <= 8:
            raise ValueError("Partições inválidas")

        # Validação da projection
        projection = c.get("projection", {})

        if projection.get("_id") == 0 or (
            c["campo_watermark"]
            and projection.get(c["campo_watermark"]) == 0
        ):
            raise ValueError(
                "Projection não pode excluir chaves de controle"
            )

        if any(v != 0 for v in projection.values()):
            raise ValueError(
                "Este projeto utiliza somente projection de exclusão"
            )

        # Validação do Data Contract
        contract = c.get("contract")

        if not isinstance(contract, dict):
            raise ValueError(f"{name}: contrato ausente")

        required = contract.get("required")
        optional = contract.get("optional")

        if not isinstance(required, dict) or not isinstance(optional, dict):
            raise ValueError(f"{name}: contrato inválido")

        if required.get("_id") != "id":
            raise ValueError(
                f"{name}: contrato sem identificador obrigatório"
            )

        if required.keys() & optional.keys():
            raise ValueError(
                f"{name}: campos duplicados no contrato"
            )

        for field_type in [
            *required.values(),
            *optional.values()
        ]:
            if field_type not in allowed_types:
                raise ValueError(
                    f"{name}: tipo inválido no contrato"
                )

        if c["modo_carga"] == "incremental":
            if required.get(c["campo_watermark"]) != "datetime":
                raise ValueError(
                    f"{name}: watermark ausente no contrato"
                )

    if not seen:
        raise ValueError("Configuração sem coleções")

    return cfg
