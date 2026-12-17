import dataclasses
import datetime as dt

from mflix_ingestion.control import RunRecord, _spark_schema_ddl


def test_schema_do_log_na_ordem_do_runrecord():
    ddl_cols = [c.split()[0] for c in _spark_schema_ddl().split(", ")]
    assert ddl_cols == [f.name for f in dataclasses.fields(RunRecord)]


def test_colunas_obrigatorias_r5():
    cols = {f.name for f in dataclasses.fields(RunRecord)}
    assert {"_ingestion_id", "collection", "load_type", "watermark_inicial", "watermark_final",
            "qtd_lida_origem", "qtd_gravada_destino", "start_time", "end_time", "duracao_seg",
            "status", "mensagem_erro"} <= cols


def test_runrecord_finish():
    start = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    r = RunRecord("id", "p", "db", "c", start_time=start, qtd_lida_origem=3)
    r.finish("SUCCESS", start + dt.timedelta(seconds=2.5))
    t = r.as_tuple()
    assert r.duracao_seg == 2.5 and r._ingestion_date == start.date()
    assert isinstance(t[[f.name for f in dataclasses.fields(RunRecord)].index("qtd_lida_origem")], int)
