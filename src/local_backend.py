"""Backend local (sem Spark/Databricks): Delta Lake em disco via `deltalake` (delta-rs).

Implementa as MESMAS interfaces usadas pelo `IngestionPipeline`:
- LocalControl      <-> DeltaControl   (ensure_table, get_last_watermark, write_run_log)
- LocalBronzeWriter <-> BronzeWriter   (load -> contagens para a reconciliação R8)

Mesma lógica de Bronze (R4/R6/R7): documento bruto em `_raw_json`, `_source_id`, `_row_hash`,
colunas de rastreabilidade, particionamento por `_ingestion_date`, MERGE idempotente por
(_source_id, _row_hash) e quarentena para registros sem `_id`/JSON inválido.
Leitura da landing em lotes (memória limitada).
"""
import datetime
import hashlib
import json
import os
from dataclasses import asdict
from typing import Optional

import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable, write_deltalake

from .config import CollectionParams
from .control import LOG_COLUMNS, RunLog
from .loader import SOURCE_PATH

CHUNK = 5000

LOG_SCHEMA = pa.schema([
    ("_ingestion_id", pa.string()), ("collection", pa.string()), ("load_type", pa.string()),
    ("watermark_inicial", pa.string()), ("watermark_final", pa.string()),
    ("qtd_lida_origem", pa.int64()), ("qtd_gravada_destino", pa.int64()),
    ("start_time", pa.timestamp("us", "UTC")), ("end_time", pa.timestamp("us", "UTC")),
    ("duracao_seg", pa.float64()),
    ("status", pa.string()), ("mensagem_erro", pa.string()),
    ("qtd_ignorada_duplicada", pa.int64()), ("qtd_quarentena", pa.int64()),
])

BRONZE_SCHEMA = pa.schema([
    ("_raw_json", pa.string()), ("_source_id", pa.string()), ("_row_hash", pa.string()),
    ("_ingestion_id", pa.string()), ("_ingestion_timestamp", pa.timestamp("us", "UTC")),
    ("_source_path", pa.string()), ("_load_type", pa.string()), ("_ingestion_date", pa.date32()),
])

QUARANTINE_SCHEMA = pa.schema([
    ("collection", pa.string()), ("_ingestion_id", pa.string()),
    ("_ingestion_timestamp", pa.timestamp("us", "UTC")),
    ("motivo", pa.string()), ("_raw_json", pa.string()),
])


def _table_path(root: str, name: str) -> str:
    """'bronze.movies' -> <root>/bronze/movies"""
    return os.path.join(root, *name.split("."))


class LocalControl:
    def __init__(self, root: str, cfg: dict):
        self.path = _table_path(root, f"{cfg['target']['bronze_schema']}.{cfg['target']['control_table']}")

    def ensure_table(self) -> None:
        if not DeltaTable.is_deltatable(self.path):
            os.makedirs(self.path, exist_ok=True)
            write_deltalake(self.path, LOG_SCHEMA.empty_table(), mode="overwrite")

    def read_all(self) -> pa.Table:
        return DeltaTable(self.path).to_pyarrow_table()

    def get_last_watermark(self, collection: str) -> Optional[str]:
        t = self.read_all()
        mask = pc.and_(
            pc.and_(pc.equal(t["collection"], collection), pc.equal(t["status"], "SUCCESS")),
            pc.is_valid(t["watermark_final"]),
        )
        t = t.filter(mask)
        if t.num_rows == 0:
            return None
        t = t.sort_by([("end_time", "descending")])
        return t["watermark_final"][0].as_py()

    def write_run_log(self, log: RunLog) -> None:
        row = asdict(log)
        tbl = pa.Table.from_pylist([{k: row[k] for k in LOG_COLUMNS}], schema=LOG_SCHEMA)
        write_deltalake(self.path, tbl, mode="append")


class LocalBronzeWriter:
    def __init__(self, root: str, cfg: dict):
        self.root = root
        self.cfg = cfg
        self.partition_col = cfg["target"].get("partition_column", "_ingestion_date")
        self.quarantine_path = _table_path(root, cfg["schema"]["quarantine_table"])

    def table_for(self, params: CollectionParams) -> str:
        return _table_path(self.root, params.destino)

    @staticmethod
    def _ensure(path: str, schema: pa.Schema, partition_by=None):
        if not DeltaTable.is_deltatable(path):
            os.makedirs(path, exist_ok=True)
            write_deltalake(path, schema.empty_table(), mode="overwrite", partition_by=partition_by)

    @staticmethod
    def _parse(line: str):
        """-> (_source_id|None, raw). Sem JSON válido ou sem _id => None (quarentena, R7)."""
        try:
            doc = json.loads(line)
            sid = doc.get("_id") if isinstance(doc, dict) else None
            return (None if sid is None else str(sid)), line
        except ValueError:
            return None, line

    def _chunks(self, path: str):
        buf = []
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.rstrip("\n")
                if line == "":
                    continue
                buf.append(line)
                if len(buf) >= CHUNK:
                    yield buf
                    buf = []
        if buf:
            yield buf

    def load(self, path: str, params: CollectionParams, ingestion_id: str) -> dict:
        target = self.table_for(params)
        self._ensure(target, BRONZE_SCHEMA, [self.partition_col])
        self._ensure(self.quarantine_path, QUARANTINE_SCHEMA)
        dt = DeltaTable(target)

        now = datetime.datetime.now(datetime.timezone.utc)
        today = now.date()
        res = dict(total=0, inseridos=0, ignorados=0, quarentena=0, duplicados_lote=0)

        for lines in self._chunks(path):
            res["total"] += len(lines)
            valid, bad, seen = [], [], set()
            for line in lines:
                sid, raw = self._parse(line)
                if sid is None:
                    bad.append(raw)
                    continue
                h = hashlib.sha256(raw.encode("utf-8")).hexdigest()
                if (sid, h) in seen:
                    res["duplicados_lote"] += 1
                    continue
                seen.add((sid, h))
                valid.append((raw, sid, h))

            if bad:
                q = pa.table({
                    "collection": [params.collection] * len(bad),
                    "_ingestion_id": [ingestion_id] * len(bad),
                    "_ingestion_timestamp": [now] * len(bad),
                    "motivo": ["_source_id nulo ou JSON inválido"] * len(bad),
                    "_raw_json": bad,
                }, schema=QUARANTINE_SCHEMA)
                write_deltalake(self.quarantine_path, q, mode="append")
                res["quarentena"] += len(bad)

            if not valid:
                continue
            n = len(valid)
            src = pa.table({
                "_raw_json": [v[0] for v in valid], "_source_id": [v[1] for v in valid],
                "_row_hash": [v[2] for v in valid], "_ingestion_id": [ingestion_id] * n,
                "_ingestion_timestamp": [now] * n, "_source_path": [SOURCE_PATH] * n,
                "_load_type": [params.modo_carga] * n, "_ingestion_date": [today] * n,
            }, schema=BRONZE_SCHEMA)
            m = (
                dt.merge(src, "t._source_id = s._source_id AND t._row_hash = s._row_hash",
                         source_alias="s", target_alias="t")
                .when_not_matched_insert_all().execute()
            )
            ins = int(m.get("num_target_rows_inserted", 0))
            res["inseridos"] += ins
            res["ignorados"] += n - ins
        return res
