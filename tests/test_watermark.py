import datetime as dt

import pytest

from mflix_ingestion.watermark import (
    Watermark,
    after_key_filter,
    build_query,
    deserialize_id,
    deserialize_value,
    max_value,
    serialize_value,
    sort_spec,
)

D = dt.datetime(2016, 1, 1, 12, 0, tzinfo=dt.timezone.utc)


def test_sort_spec():
    assert sort_spec(None) == [("_id", 1)]
    assert sort_spec("date") == [("date", 1), ("_id", 1)]


def test_after_key_full_por_id():
    assert after_key_filter(None, None, None) == {}
    assert after_key_filter(None, None, "abc") == {"_id": {"$gt": "abc"}}


def test_after_key_composto():
    assert after_key_filter("date", D, "x") == {
        "$or": [{"date": {"$gt": D}}, {"date": D, "_id": {"$gt": "x"}}]
    }


def test_after_key_somente_valor():
    assert after_key_filter("date", D, None) == {"date": {"$gt": D}}


def test_after_key_bloco_de_nulos():
    f = after_key_filter("lastupdated", None, "x")
    assert f == {"$or": [
        {"lastupdated": {"$exists": True, "$ne": None}},
        {"lastupdated": None, "_id": {"$gt": "x"}},
    ]}


def test_build_query_combina_watermark_e_retomada():
    start = Watermark(D, "a")
    resume = Watermark(D + dt.timedelta(days=1), "b")
    q = build_query("date", start, resume)
    assert list(q) == ["$and"] and len(q["$and"]) == 2


def test_build_query_vazio():
    assert build_query("date", None, None) == {}
    assert build_query("date", Watermark(), None) == {}


def test_serializacao_datetime_roundtrip():
    s = serialize_value(D, "datetime")
    assert s == "2016-01-01T12:00:00+00:00"
    assert deserialize_value(s, "datetime") == D


def test_datetime_naive_assumido_utc():
    naive = dt.datetime(2016, 1, 1, 12, 0)
    assert deserialize_value(serialize_value(naive, "datetime"), "datetime") == D


def test_string_e_number():
    assert deserialize_value("2015-08-26 00:03:50.133000000", "string") == "2015-08-26 00:03:50.133000000"
    assert deserialize_value("10", "number") == 10
    assert deserialize_value("1.5", "number") == 1.5
    assert deserialize_value(None, "string") is None


def test_lastupdated_lexicografico_equivale_cronologico():
    a, b = "2015-08-26 00:03:50.133000000", "2015-09-01 00:00:00.000000000"
    assert max_value(a, b) == b


def test_deserialize_id_objectid():
    bson = pytest.importorskip("bson")
    oid = bson.ObjectId()
    assert deserialize_id(str(oid)) == oid
    assert deserialize_id("nao-e-objectid") == "nao-e-objectid"


def test_max_value_ignora_none():
    assert max_value(None, 3) == 3
    assert max_value(3, None) == 3
    assert max_value(3, 5) == 5
