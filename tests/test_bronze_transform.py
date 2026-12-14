"""Testa a montagem das colunas da Bronze com Spark local (sem Delta/Auto Loader).
Pulado automaticamente se o pyspark não estiver instalado."""

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from mflix_ingestion.bronze import BRONZE_COLUMNS, build_bronze_columns  # noqa: E402

IID = "0f8fad5b-d9cb-469f-a165-70867728950e"
ARQ = f"/Volumes/c/landing/mflix/comments/comments_20261212T103000_{IID}_incremental_part0001.jsonl"


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("teste-bronze")
         .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


def test_colunas_de_controle_e_quarentena(spark):
    linhas = [
        ('{"_id": "5a9427648b0beebeb69579cc", "name": "Ned", "campo_novo": 1}', ARQ),
        ('{"name": "sem id"}', ARQ),
        ('{json quebrado', ARQ),
    ]
    df = spark.createDataFrame(linhas, "value string, _source_file string")
    out = build_bronze_columns(df, "comments", "dump/sample_mflix")

    assert out.columns == BRONZE_COLUMNS
    rows = out.orderBy("_source_id").collect()
    ok = [r for r in rows if r["_source_id"]][0]
    assert ok["_source_id"] == "5a9427648b0beebeb69579cc"
    assert ok["_ingestion_id"] == IID
    assert ok["_load_type"] == "incremental"
    assert str(ok["_ingestion_date"]) == "2026-12-12"
    assert ok["_source_path"] == "dump/sample_mflix"
    assert ok["_quarantine_reason"] is None
    assert '"campo_novo": 1' in ok["payload"]  # schema drift preservado no payload
    assert len(ok["_record_hash"]) == 64

    invalidos = [r for r in rows if not r["_source_id"]]
    assert len(invalidos) == 2  # nada descartado em silêncio
    assert all(r["_quarantine_reason"] for r in invalidos)
    assert all(r["payload"] for r in invalidos)  # conteúdo original preservado


def test_mesmo_documento_gera_mesmo_hash(spark):
    doc = '{"_id": "1", "x": 2}'
    df = spark.createDataFrame([(doc, ARQ), (doc, ARQ)], "value string, _source_file string")
    out = build_bronze_columns(df, "comments", "x")
    assert out.select("_record_hash").distinct().count() == 1


def test_metricas_do_lote_para_reconciliacao(spark):
    from mflix_ingestion.quality import metricas_lote
    linhas = [('{"_id": "a"}',), ('{"_id": "a"}',), ('{"_id": "b"}',), ('{"sem": "id"}',)]
    m = metricas_lote(spark.createDataFrame(linhas, "value string"))
    assert m == {"qtd_landing": 4, "qtd_source_id_nulo": 1, "pct_source_id_nulo": 25.0, "qtd_duplicados_lote": 1}
