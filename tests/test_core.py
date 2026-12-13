
import base64
import unittest

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from bson import BSON, ObjectId, json_util
from bson.int64 import Int64

from src.configuration import read_config
from src.core import (
    content_hash,
    query_for,
    watermark_iso,
    validate_config
)
from src.extract import encode_document, validate_document

class CoreTests(unittest.TestCase):

    def test_hash_order(self):
        self.assertEqual(
            content_hash('{"a":1,"b":2}'),
            content_hash('{"b":2,"a":1}')
        )

    def test_hash_changes(self):
        self.assertNotEqual(
            content_hash('{"a":[1,2]}'),
            content_hash('{"a":[2,1]}')
        )

    def test_bson_type(self):
        self.assertNotEqual(
            content_hash('{"a":{"$numberInt":"1"}}'),
            content_hash('{"a":{"$numberLong":"1"}}')
        )


    def test_initial(self):
        self.assertEqual(
            query_for("incremental", "date", None),
            {}
        )

    def test_full(self):
        self.assertEqual(
            query_for("full", None, "2026-01-01T00:00:00.000+00:00"),
            {}
        )

    def test_strict_watermark(self):
        query = query_for(
            "incremental",
            "date",
            "2026-01-02T00:00:00.000+00:00"
        )

        self.assertEqual(
            query,
            {"date": {"$gt": datetime(2026, 1, 2, tzinfo=timezone.utc)}}
        )

    def test_invalid_mode(self):
        with self.assertRaises(ValueError):
            query_for("invalid", "date", None)

    def test_watermark_utc(self):
        self.assertEqual(
            watermark_iso(datetime(2026, 1, 1)),
            "2026-01-01T00:00:00.000+00:00"
        )

        self.assertIsNone(watermark_iso("bad"))


    def test_config(self):
        root = Path(__file__).resolve().parents[1]
        cfg = read_config(root)

        self.assertEqual(len(cfg["collections"]), 6)

    def test_select_comments(self):
        root = Path(__file__).resolve().parents[1]
        cfg = read_config(root, selection="comments")

        self.assertEqual(
            [c["collection"] for c in cfg["collections"]],
            ["comments"]
        )

        with self.assertRaises(ValueError):
            read_config(root, selection="absent")


    def test_schema_drift(self):
        doc_a = {
            "_id": ObjectId(),
            "title": "Movie A",
            "year": 2020
        }

        doc_b = {
            "_id": ObjectId(),
            "title": "Movie B",
            "year": "2021",
            "rating": 8.5,
            "genres": ["Drama", "Action"]
        }

        row_a = encode_document(doc_a)
        row_b = encode_document(doc_b)

        self.assertEqual(set(row_a), set(row_b))

        self.assertEqual(
            json_util.loads(row_a["body"]),
            doc_a
        )

        self.assertEqual(
            json_util.loads(row_b["body"]),
            doc_b
        )

    def test_bson_round_trip(self):
        doc = {
            "_id": ObjectId(),
            "views": Int64(1000),
            "location": {
                "coordinates": [-38.5, -3.7]
            }
        }

        row = encode_document(doc)
        restored = json_util.loads(row["body"])

        self.assertEqual(restored, doc)
        self.assertIsInstance(restored["views"], Int64)
        self.assertEqual(row["_source_id"], str(doc["_id"]))


    def test_invalid_watermark(self):
        doc = {
            "_id": ObjectId(),
            "date": "invalid"
        }

        row = encode_document(doc, "date")

        self.assertIsNone(row["_source_watermark"])
        self.assertIsNotNone(row["_quarantine_reason"])
        self.assertIsNotNone(row["body"])

    def test_missing_source_id(self):
        row = encode_document({"title": "Movie A"})

        self.assertIsNone(row["_source_id"])


    def test_rescue_bson(self):
        doc = {
            "_id": ObjectId(),
            "title": "Rescue test"
        }

        with patch(
            "src.extract.content_hash",
            side_effect=ValueError("Simulated serialization error")
        ):
            row = encode_document(doc)

        self.assertIsNone(row["body"])
        self.assertIsNotNone(row["_rescue_bson_base64"])
        self.assertIsNotNone(row["_quarantine_reason"])
        self.assertIsNotNone(row["_record_hash"])

        raw = base64.b64decode(row["_rescue_bson_base64"])
        restored = BSON(raw).decode()

        self.assertEqual(restored, doc)

    def test_rescue_failure(self):
        doc = {
            "_id": ObjectId(),
            "title": "Invalid document"
        }

        with patch(
            "src.extract.content_hash",
            side_effect=ValueError("JSON error")
        ):
            with patch(
                "src.extract.BSON.encode",
                side_effect=ValueError("BSON error")
            ):
                with self.assertRaises(ValueError):
                    encode_document(doc)

    def test_contract_valid_document(self):
        contract = {
            "required": {
                "_id": "id",
                "date": "datetime"
            },
            "optional": {
                "text": "string"
            }
        }

        doc = {
            "_id": ObjectId(),
            "date": datetime.now(timezone.utc),
            "text": "Valid comment"
        }

        self.assertEqual(
            validate_document(doc, contract),
            []
        )

    def test_contract_missing_required(self):
        contract = {
            "required": {"_id": "id"},
            "optional": {}
        }

        self.assertEqual(
            validate_document({}, contract),
            ["_id"]
        )

    def test_contract_invalid_watermark(self):
        contract = {
            "required": {"date": "datetime"},
            "optional": {}
        }

        self.assertEqual(
            validate_document({"date": "invalid"}, contract),
            ["date"]
        )

    def test_contract_invalid_optional_type(self):
        contract = {
            "required": {"_id": "id"},
            "optional": {"genres": "array"}
        }

        doc = {
            "_id": ObjectId(),
            "genres": "Drama"
        }

        self.assertEqual(
            validate_document(doc, contract),
            ["genres"]
        )

    def test_contract_schema_evolution(self):
        contract = {
            "required": {"_id": "id"},
            "optional": {"title": "string"}
        }

        doc = {
            "_id": ObjectId(),
            "title": None,
            "new_field": {"value": 10}
        }

        self.assertEqual(
            validate_document(doc, contract),
            []
        )

    def test_contract_missing_configuration(self):
        root = Path(__file__).resolve().parents[1]
        cfg = read_config(root)

        cfg["collections"][0].pop("contract")

        with self.assertRaises(ValueError):
            validate_config(cfg)


if __name__ == "__main__":
    unittest.main()
