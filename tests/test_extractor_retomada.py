"""Retry com retomada: após erro de rede, a leitura continua da última chave lida,
sem duplicar nem perder documentos."""
import pytest

pytest.importorskip("pymongo")
from pymongo.errors import AutoReconnect  # noqa: E402

from mflix_ingestion.config import CollectionConfig  # noqa: E402
from mflix_ingestion.extractor import MongoExtractor  # noqa: E402
from mflix_ingestion.watermark import Watermark  # noqa: E402

DOCS = [{"_id": i, "date": 100 + i // 2} for i in range(10)]  # datas repetidas (empates)


def _matches(doc, q):
    if not q:
        return True
    if "$and" in q:
        return all(_matches(doc, c) for c in q["$and"])
    if "$or" in q:
        return any(_matches(doc, c) for c in q["$or"])
    for field, cond in q.items():
        v = doc.get(field)
        if isinstance(cond, dict):
            if "$gt" in cond and not (v is not None and v > cond["$gt"]):
                return False
        elif v != cond:
            return False
    return True


class FakeCursor:
    def __init__(self, docs, fail_after):
        self.docs, self.fail_after = docs, fail_after

    def __iter__(self):
        for i, d in enumerate(self.docs):
            if self.fail_after is not None and i == self.fail_after:
                raise AutoReconnect("conexão perdida")
            yield d

    def close(self):
        pass


class FakeCollection:
    def __init__(self, fail_after_calls):
        self.calls = []
        self.fail_after_calls = list(fail_after_calls)

    def find(self, filter, projection, sort, batch_size, allow_disk_use):
        self.calls.append(filter)
        keys = [k for k, _ in sort]
        docs = sorted((d for d in DOCS if _matches(d, filter)), key=lambda d: tuple(d[k] for k in keys))
        fail = self.fail_after_calls.pop(0) if self.fail_after_calls else None
        return FakeCursor(docs, fail)


def _extractor(fake):
    ex = MongoExtractor("mongodb://localhost:1", retry_cfg={"max_tentativas": 3}, sleep=lambda s: None)
    ex._collection = lambda db, coll: fake
    return ex


def cc(modo="incremental"):
    return CollectionConfig(database="db", collection="c", modo_carga=modo, destino="a.b.c",
                            campo_watermark="date" if modo == "incremental" else None,
                            tipo_watermark="number" if modo == "incremental" else None)


def test_incremental_retoma_sem_duplicar():
    fake = FakeCollection([3, 4])  # falha 2 vezes
    got = [d["_id"] for d in _extractor(fake).iter_documents(cc())]
    assert got == list(range(10)) and len(fake.calls) == 3


def test_incremental_a_partir_de_watermark_com_empate():
    # watermark = (date=102, _id=4): o _id=5 (mesma data) NÃO pode ser perdido
    got = [d["_id"] for d in _extractor(FakeCollection([])).iter_documents(cc(), Watermark(102, 4))]
    assert got == [5, 6, 7, 8, 9]


def test_full_retoma_por_id():
    got = [d["_id"] for d in _extractor(FakeCollection([5])).iter_documents(cc("full"))]
    assert got == list(range(10))


def test_desiste_apos_max_tentativas():
    with pytest.raises(AutoReconnect):
        list(_extractor(FakeCollection([0, 0, 0])).iter_documents(cc()))
