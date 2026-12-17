import datetime as dt
import json
import os

import pytest

from mflix_ingestion.landing import (
    LandingWriter,
    list_pending_manifests,
    mark_manifest_processed,
    write_manifest,
)
from mflix_ingestion.utils import backoff_delay, retry, to_json_line


# ----------------------------------------------------------------- utils
def test_to_json_line_tipos_bson():
    bson = pytest.importorskip("bson")
    oid = bson.ObjectId("5a9427648b0beebeb69579cc")
    doc = {"_id": oid, "date": dt.datetime(2012, 3, 26, 23, 20, 16, tzinfo=dt.timezone.utc),
           "nested": {"x": [1, 2.5]}, "dec": bson.Decimal128("1.10"), "nome": "João"}
    out = json.loads(to_json_line(doc))
    assert out["_id"] == "5a9427648b0beebeb69579cc"
    assert out["date"] == "2012-03-26T23:20:16+00:00"
    assert out["nested"] == {"x": [1, 2.5]}
    assert out["dec"] == "1.10"
    assert "João" in to_json_line(doc)  # ensure_ascii=False
    assert "\n" not in to_json_line(doc)


def test_backoff_exponencial_limitado():
    assert [backoff_delay(i, 2, 60, jitter=False) for i in (1, 2, 3, 4, 10)] == [2, 4, 8, 16, 60]


def test_retry_recupera_e_desiste():
    sleeps = []
    calls = {"n": 0}

    @retry((ConnectionError,), max_attempts=3, base=1, max_delay=5, sleep=sleeps.append)
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("down")
        return "ok"

    assert flaky() == "ok" and len(sleeps) == 2

    @retry((ConnectionError,), max_attempts=2, base=1, max_delay=5, sleep=lambda s: None)
    def always():
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        always()


def test_retry_nao_repete_erro_nao_transitorio():
    @retry((ConnectionError,), max_attempts=5, sleep=lambda s: None)
    def bug():
        raise ValueError("bug")

    with pytest.raises(ValueError):
        bug()


# --------------------------------------------------------------- landing
def test_landing_rotacao_e_publicacao(tmp_path):
    staging, final = str(tmp_path / "_staging" / "run"), str(tmp_path / "final")
    w = LandingWriter(staging, final, max_records_per_file=2)
    for i in range(5):
        w.write(json.dumps({"_id": i}))
    assert not os.path.exists(final)  # nada visível antes do publish
    files = w.publish()
    assert [os.path.basename(f) for f in files] == ["part-00000.jsonl", "part-00001.jsonl", "part-00002.jsonl"]
    assert w.records == 5
    assert not os.path.exists(staging)
    lines = sum(len(open(f, encoding="utf-8").read().splitlines()) for f in files)
    assert lines == 5


def test_landing_sem_registros_nao_cria_arquivo(tmp_path):
    w = LandingWriter(str(tmp_path / "s"), str(tmp_path / "f"))
    assert w.publish() == [] and not os.path.exists(tmp_path / "f")


def test_landing_abort_em_erro(tmp_path):
    staging, final = str(tmp_path / "s"), str(tmp_path / "f")
    with pytest.raises(RuntimeError):
        with LandingWriter(staging, final) as w:
            w.write("{}")
            raise RuntimeError("falha de rede")
    assert not os.path.exists(staging) and not os.path.exists(final)


def test_manifestos(tmp_path):
    d = str(tmp_path / "m")
    write_manifest(d, {"_ingestion_id": "b", "start_time": "2026-01-02"})
    write_manifest(d, {"_ingestion_id": "a", "start_time": "2026-01-01"})
    pend = list_pending_manifests(d)
    assert [m["_ingestion_id"] for m in pend] == ["a", "b"]
    mark_manifest_processed(pend[0])
    assert [m["_ingestion_id"] for m in list_pending_manifests(d)] == ["b"]


