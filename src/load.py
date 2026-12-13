"""Carga Delta append-only e reconciliação por ID + hash."""
from pyspark.sql import functions as F
from .core import table_name

RAW_SCHEMA = """
_source_id STRING, body STRING, _record_hash STRING, _source_watermark STRING,
_rescue_bson_base64 STRING, _quarantine_reason STRING
"""
TARGET_SCHEMA = RAW_SCHEMA + """, _ingestion_id STRING, _ingestion_timestamp TIMESTAMP,
_source_path STRING, _load_type STRING, _ingestion_date DATE"""


def create_target(spark, target):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name(target)} ({TARGET_SCHEMA}) "
              "USING DELTA PARTITIONED BY (_ingestion_date)")


def read_stage(spark, result, spec, cfg, run_id):
    if result["read"] == 0:
        base = spark.createDataFrame([], RAW_SCHEMA)
    else:
        base = spark.read.schema(RAW_SCHEMA).option("mode", "FAILFAST").json(result["path"])
    return (base.withColumn("_ingestion_id", F.lit(run_id))
            .withColumn("_ingestion_timestamp", F.current_timestamp())
            .withColumn("_source_path", F.lit(f'{cfg["source_path"]}/{cfg["database"]}/{spec["collection"]}'))
            .withColumn("_load_type", F.lit(spec["modo_carga"]))
            .withColumn("_ingestion_date", F.to_date("_ingestion_timestamp")))


def quality(df):
    counts = df.agg(F.count("*").alias("n"), F.count("_source_id").alias("ids"),
                    F.countDistinct("_source_id").alias("distinct_ids"),
                    F.count("_quarantine_reason").alias("quarantine"),
                    F.count(F.when(F.col("_record_hash").isNull() |
                                   (F.col("body").isNull() & F.col("_rescue_bson_base64").isNull()), 1)).alias("bad_payload")).first()
    n = counts["n"]
    return {"stage_count": n, "pct_nulos_source_id": float(100 * (n-counts["ids"])/n) if n else 0.0,
            "qtd_ids_duplicados_lote": counts["ids"]-counts["distinct_ids"],
            "qtd_quarentena": counts["quarantine"], "bad_payload": counts["bad_payload"]}


def load(spark, df, target, partitions, run_id):
    # Único MERGE por coleção, sem UPDATE/DELETE. Origem já validada como única por ID.
    view = "ingest_stage_" + run_id.replace("-", "")
    df.repartition(partitions).createOrReplaceTempView(view)
    try:
        spark.sql(f"""MERGE INTO {table_name(target)} AS t USING {view} AS s
            ON t._source_id = s._source_id AND t._record_hash = s._record_hash
            WHEN NOT MATCHED THEN INSERT *""")
    finally:
        spark.catalog.dropTempView(view)


def reconcile(spark, df, target, run_id):
    dest = spark.table(target)
    keys = ["_source_id", "_record_hash"]
    covered = df.select(*keys).join(dest.select(*keys).distinct(), keys, "left_semi").count()
    inserted = dest.filter(F.col("_ingestion_id") == run_id).count()
    counts = dest.agg(F.count("*").alias("n"), F.countDistinct("_source_id").alias("ids")).first()
    return {"qtd_reconciliada": covered, "qtd_gravada_destino": inserted,
            "qtd_ja_existente": covered-inserted, "qtd_destino_acumulada": counts["n"],
            "qtd_ids_destino": counts["ids"]}
