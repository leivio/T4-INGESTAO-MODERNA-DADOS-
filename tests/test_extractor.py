import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from bson import ObjectId
from pymongo.errors import AutoReconnect, OperationFailure

from src.extractor import extract


PARAMETERS = {"database": "sample_mflix", "collection": "comments", "campo_watermark": "date"}
INITIAL = "2026-12-16T10:00:00.000+00:00"


def make_client(*attempts):
    client = MagicMock()
    collection = client.__getitem__.return_value.__getitem__.return_value
    cursors = []
    for attempt in attempts:
        cursor = MagicMock()
        cursor.batch_size.return_value.__enter__.return_value = iter(attempt)
        cursors.append(cursor)
    collection.find.side_effect = cursors
    return client, collection, cursors


def test_retry_discards_partial_attempt_from_the_returned_result(tmp_path, monkeypatch):
    late = {"_id": ObjectId(), "date": datetime(2026, 12, 19, tzinfo=timezone.utc)}
    stable = {"_id": ObjectId(), "date": datetime(2026, 12, 17, tzinfo=timezone.utc), "score": 10}

    def interrupted():
        yield late
        raise AutoReconnect("falha após o primeiro documento")

    client, collection, cursors = make_client(interrupted(), [stable])
    sleeps = []
    monkeypatch.setattr("src.extractor.time.sleep", sleeps.append)

    path, count, watermark = extract(client, PARAMETERS, "retry", tmp_path, {"a": 1}, INITIAL)

    assert sleeps == [1]
    assert collection.find.call_count == 2
    assert all(cursor.batch_size.call_args.args == (1000,) for cursor in cursors)
    assert count == 1
    assert watermark == "2026-12-17T00:00:00.000+00:00"
    assert path == str(tmp_path / "comments_retry_retry_1.jsonl")
    loaded = json.loads((tmp_path / "comments_retry_retry_1.jsonl").read_text(encoding="utf-8"))
    assert json.loads(loaded["_source_id"]) == {"$oid": str(stable["_id"])}
    assert json.loads(loaded["raw_json"])["score"] == {"$numberInt": "10"}
    assert (tmp_path / "comments_retry.jsonl").is_file()


def test_retry_is_bounded_and_authentication_failure_is_not_retried(tmp_path, monkeypatch):
    client, collection, _ = make_client()
    sleeps = []
    monkeypatch.setattr("src.extractor.time.sleep", sleeps.append)
    collection.find.side_effect = AutoReconnect("transitório")

    with pytest.raises(AutoReconnect):
        extract(client, PARAMETERS, "network", tmp_path)
    assert collection.find.call_count == 3
    assert sleeps == [1, 2]

    collection.find.reset_mock()
    collection.find.side_effect = OperationFailure("sem permissão", code=13)
    with pytest.raises(OperationFailure):
        extract(client, PARAMETERS, "permission", tmp_path)
    assert collection.find.call_count == 1
    assert sleeps == [1, 2]


def test_empty_batch_preserves_the_lower_bound(tmp_path):
    client, _, _ = make_client([])
    path, count, watermark = extract(client, PARAMETERS, "empty", tmp_path, watermark_inicial=INITIAL)
    assert path == str(tmp_path / "comments_empty.jsonl")
    assert count == 0
    assert watermark == INITIAL
    assert (tmp_path / "comments_empty.jsonl").read_text(encoding="utf-8") == ""
