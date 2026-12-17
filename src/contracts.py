"""Contrato técnico versionado da origem."""

import json
from pathlib import Path


BRONZE_CONTRACT = Path(__file__).resolve().parents[1] / "contracts" / "bronze.json"


def load_contract(path=BRONZE_CONTRACT):
    with Path(path).open(encoding="utf-8") as stream:
        contract = json.load(stream)
    envelope = {
        "_source_id": "non_null_canonical_extended_json",
        "raw_json": "canonical_extended_json_object",
        "document_key": "_id",
    }
    if (
        contract["version"] != 1 or contract["envelope"] != envelope
        or contract["schema_drift"] != "preserve_raw_document"
        or contract["invalid_record"] != "quarantine_and_fail_batch"
    ):
        raise ValueError("Versão ou política do contrato Bronze não suportada")
    return contract


def validate_collection(contract, parameters):
    """Recusa divergência de configuração antes de consultar a origem."""
    name = parameters["collection"]
    model = contract["collections"].get(name)
    if model is None or parameters["database"] != contract["database"]:
        raise ValueError(f"Origem fora do contrato: {name}")
    watermark = model["watermark"]
    if parameters["modo_carga"] != model["mode"]:
        raise ValueError(f"Modo de carga divergente do contrato: {name}")
    if watermark is not None and (watermark["type"] != "bson_date" or watermark["nullable"]):
        raise ValueError(f"Contrato de watermark não suportado: {name}")
    field = watermark["field"] if watermark else None
    if parameters["campo_watermark"] != field:
        raise ValueError(f"Campo de watermark divergente do contrato: {name}")
    return field
