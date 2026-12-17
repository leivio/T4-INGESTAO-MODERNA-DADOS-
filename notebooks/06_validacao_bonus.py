# Databricks notebook source
# MAGIC %pip install pymongo pyyaml

# COMMAND ----------

import sys
from pathlib import Path

project = Path.cwd()
if not (project / "src").is_dir():
    project = project.parent
sys.path.insert(0, str(project))

from datetime import datetime, timezone
import hashlib
import uuid

from bson import ObjectId
from pyspark.sql import functions as F

from src.config import CONFIG_DIR, load_collections
from src.contracts import load_contract, validate_collection
from src.extractor import encode_document
from src.quality import record_hash
from src.silver import publish_movies

spark.conf.set("spark.sql.session.timeZone", "UTC")
schema = "mflix.validacao_bonus_" + uuid.uuid4().hex[:10]
spark.sql(f"CREATE SCHEMA {schema}")

validacao = [validate_collection(load_contract(), p) for p in load_collections()]
assert len(validacao) == 6 and validacao.count("date") == 1

movie_id = ObjectId("000000000000000000000001")
other_id = ObjectId("000000000000000000000002")
t1 = datetime(2024, 1, 1, tzinfo=timezone.utc)
t2 = datetime(2024, 1, 2, tzinfo=timezone.utc)
examples = [
    ({"_id": movie_id, "title": "Antigo", "cast": ["Antigo"]}, t1),
    ({"_id": movie_id, "title": "Atual", "imdb": {"rating": 7.0}, "cast": ["Ana", "Bia", "Ana"], "genres": ["Drama", "Aventura"]}, t2),
    ({"_id": other_id, "title": "Segundo", "year": "inválido"}, t2),
]
raw = [(encoded["_source_id"], encoded["raw_json"], when)
       for movie, when in examples for encoded in [encode_document(movie)]]
bronze = spark.createDataFrame(raw, "_source_id STRING, raw_json STRING, _ingestion_timestamp TIMESTAMP")
bronze = bronze.withColumn("_record_hash", record_hash(F.col("raw_json")))
for row in bronze.select("raw_json", "_record_hash").collect():
    assert row._record_hash == hashlib.sha256(row.raw_json.encode("utf-8")).hexdigest()
source = f"{schema}.bronze_fixture"
bronze.write.format("delta").saveAsTable(source)

publish_movies(spark, source, schema)
publish_movies(spark, source, schema)
movies = spark.table(f"{schema}.movies")
assert movies.count() == 2
assert spark.table(f"{schema}.movies_versions").count() == 2
assert movies.where("title = 'Atual' AND imdb_rating = 7").count() == 1
assert movies.where("title = 'Segundo' AND year IS NULL AND array_contains(quality_issues, 'year')").count() == 1
assert spark.table(f"{schema}.movie_cast").count() == 2
assert spark.table(f"{schema}.movie_genres").count() == 2

log = spark.createDataFrame(
    [("x1", "comments", t1, "SUCCESS", 100, 3, 6.0, 0, 0, 0, 100),
     ("x2", "comments", t2, "FAILED", 0, 0, 2.0, 1, 0, 0, 0)],
    "_ingestion_id STRING, collection STRING, start_time TIMESTAMP, status STRING, "
    "qtd_lida_origem BIGINT, qtd_gravada_destino BIGINT, duracao_seg DOUBLE, "
    "chaves_nulas_lote BIGINT, duplicados_lote BIGINT, qtd_ausente_destino BIGINT, qtd_preparada BIGINT",
)
log_name = f"{schema}.log_fixture"
log.write.format("delta").saveAsTable(log_name)
queries = {
    name: (CONFIG_DIR.parent / "dashboards" / f"{name}.sql").read_text(encoding="utf-8")
    .replace("mflix.control.control_ingestion_log", log_name)
    for name in ("resumo", "volume_diario", "por_colecao")
}
summary = spark.sql(queries["resumo"]).first()
assert (summary.lidos, summary.gravados, summary.duracao_media_seg, summary.taxa_falha_percentual) == (100, 3, 4.0, 50.0)
assert spark.sql(queries["volume_diario"]).count() == 2
assert spark.sql(queries["por_colecao"]).first().ultimo_status == "FAILED"
print(f"PASSOU: Silver, idempotência, hash, contrato e consultas do painel em {schema}.")
