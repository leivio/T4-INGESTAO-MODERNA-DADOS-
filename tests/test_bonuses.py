import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml
from bson import ObjectId, json_util

from src.config import load_collections
from src.contracts import load_contract, validate_collection
from src.extractor import encode_document
from src.silver import FIELDS, normalize_movie
from src.watermark import build_filter


ROOT = Path(__file__).resolve().parents[1]


def fields(raw):
    return dict(zip((name for name, _ in FIELDS), normalize_movie(raw), strict=True))


def test_silver_flattens_extended_json_and_normalizes_arrays():
    data = {
        "_id": ObjectId("000000000000000000000001"), "title": " Filme ", "year": 2021,
        "imdb": {"rating": 7.4, "votes": 122, "id": 44},
        "tomatoes": {"viewer": {"rating": 4, "numReviews": 20}, "critic": {"meter": 92}, "fresh": 5},
        "cast": ["Ana", " Ana ", "Bia"], "genres": ["Drama", "Aventura"],
    }
    movie = fields(json_util.dumps(data, json_options=json_util.CANONICAL_JSON_OPTIONS))
    assert movie["title"] == "Filme"
    assert movie["year"] == 2021
    assert movie["imdb_rating"] == 7.4
    assert movie["imdb_votes"] == 122
    assert movie["tomatoes_viewer_reviews"] == 20
    assert movie["tomatoes_critic_meter"] == 92
    assert movie["tomatoes_fresh"] == 5
    assert movie["cast_members"] == ["Ana", "Bia"]
    assert movie["genres"] == ["Drama", "Aventura"]
    assert movie["quality_issues"] == []


def test_silver_reports_incompatible_types_and_keeps_optional_fields_nullable():
    movie = fields('{"year":"2021.5","imdb":{"rating":"NaN"},"cast":["Ana",3],"genres":"Drama"}')
    assert movie["title"] is None
    assert movie["year"] is None
    assert movie["imdb_rating"] is None
    assert movie["cast_members"] == ["Ana"]
    assert movie["genres"] == []
    assert movie["quality_issues"] == ["year", "imdb.rating", "cast", "genres"]
    assert fields('{"year":"2021"}')["year"] == 2021


def test_contract_covers_all_six_collections_and_rejects_wrong_watermark():
    contract = load_contract()
    fields_by_collection = {p["collection"]: validate_collection(contract, p) for p in load_collections()}
    assert len(fields_by_collection) == 6
    assert {collection: name for collection, name in fields_by_collection.items() if name} == {"comments": "date"}
    comments = next(p for p in load_collections() if p["collection"] == "comments")
    with pytest.raises(ValueError, match="watermark"):
        validate_collection(contract, {**comments, "campo_watermark": "text"})


def test_contract_rejects_unsupported_version(tmp_path):
    contract = tmp_path / "bronze.json"
    contract.write_text(json.dumps({**load_contract(), "version": 2}), encoding="utf-8")
    with pytest.raises(ValueError, match="contrato"):
        load_contract(contract)


def test_watermark_filter_uses_strict_bson_date():
    config = {"modo_carga": "incremental", "campo_watermark": "date"}
    watermark = "2026-12-17T03:27:32.652+00:00"
    threshold = datetime(2026, 12, 17, 3, 27, 32, 652000, tzinfo=timezone.utc)
    assert build_filter(config, None) == {}
    assert build_filter(config, watermark) == {"date": {"$gt": threshold}}
    assert build_filter({**config, "modo_carga": "full"}, watermark) == {}


def test_canonical_payload_produces_stable_hash():
    doc = {"_id": 1, "title": "Filme", "year": 2021}
    first = encode_document(doc)["raw_json"]
    second = encode_document(dict(reversed(list(doc.items()))))["raw_json"]
    changed = encode_document({**doc, "year": 2022})["raw_json"]
    assert first == second
    assert hashlib.sha256(first.encode()).digest() != hashlib.sha256(changed.encode()).digest()


def test_job_dependencies_schedule_and_notification():
    definition = yaml.safe_load((ROOT / "resources/ingestion.job.yml").read_text(encoding="utf-8"))
    job = definition["resources"]["jobs"]["t4_ingestao"]
    path = ROOT / "resources"
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert job["schedule"]["pause_status"] == "PAUSED"
    assert job["schedule"]["timezone_id"] == "America/Sao_Paulo"
    assert job["email_notifications"]["on_failure"] == ["${var.failure_email}"]
    assert tasks["ingestao_bronze"]["max_retries"] == 2
    assert tasks["validacao_bronze"]["depends_on"] == [{"task_key": "ingestao_bronze"}]
    assert tasks["silver_movies"]["depends_on"] == [{"task_key": "validacao_bronze"}]
    for task in tasks.values():
        assert task["timeout_seconds"] > 0
        assert (path / task["notebook_task"]["notebook_path"]).is_file()


def test_dashboard_references_versioned_read_only_sql():
    root = ROOT / "dashboards"
    dashboard = json.loads((root / "Observabilidade-Mflix.lvdash.json").read_text(encoding="utf-8"))
    datasets = {d["name"]: d for d in dashboard["datasets"]}
    assert set(datasets) == {"resumo", "volume_diario", "por_colecao"}
    for name, dataset in datasets.items():
        query = "".join(dataset["queryLines"])
        assert query == (root / f"{name}.sql").read_text(encoding="utf-8").strip().rstrip(";")
        assert "mflix.control.control_ingestion_log" in query
    assert len(dashboard["pages"][0]["layout"]) == 6
    for panel in dashboard["pages"][0]["layout"]:
        assert panel["widget"]["queries"][0]["query"]["datasetName"] in datasets
