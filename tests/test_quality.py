import json

import pytest

from src.quality import landing_error


def envelope(source_id, document):
    return json.dumps({"_source_id": json.dumps(source_id), "raw_json": json.dumps(document)})


@pytest.mark.parametrize(
    ("line", "field", "reason"),
    [
        ("{broken", None, "JSONL_INVALIDO"),
        ("[]", None, "JSONL_INVALIDO"),
        (envelope(None, {"_id": None}), None, "ID_INVALIDO"),
        (envelope(1, []), None, "DOCUMENTO_INVALIDO"),
        (envelope(1, {"_id": 2}), None, "ID_DIVERGENTE"),
        (envelope(1, {"_id": 1}), "date", "WATERMARK_INVALIDA"),
        (envelope(1, {"_id": 1, "date": {"$date": {"$numberLong": "x"}}}), "date", "WATERMARK_INVALIDA"),
        (envelope(1, {"_id": 1, "date": {"$date": {"$numberLong": "0"}}}), "date", None),
        (envelope(1, {"_id": 1, "new_field": [1, "new"]}), None, None),
    ],
)
def test_landing_validation(line, field, reason):
    assert landing_error(line, field) == reason
