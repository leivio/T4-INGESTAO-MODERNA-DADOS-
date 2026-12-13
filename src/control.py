"""Controle e watermark: somente execuções SUCCESS avançam o cursor lógico."""
from pyspark.sql import functions as F
from .core import table_name

LOG_SCHEMA = """
_ingestion_id STRING, database STRING, collection STRING, destino STRING,
load_type STRING, watermark_inicial STRING, watermark_final STRING,
qtd_lida_origem BIGINT, qtd_esperada_origem BIGINT, qtd_gravada_destino BIGINT,
qtd_ja_existente BIGINT, qtd_reconciliada BIGINT, qtd_origem_acumulada BIGINT,
qtd_destino_acumulada BIGINT, qtd_ids_destino BIGINT,
pct_nulos_source_id DOUBLE, qtd_ids_duplicados_lote BIGINT, qtd_quarentena BIGINT,
start_time TIMESTAMP, end_time TIMESTAMP, duracao_seg DOUBLE, status STRING,
mensagem_erro STRING
"""


def create_log(spark, table):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name(table)} ({LOG_SCHEMA}) USING DELTA")


def last_watermark(spark, table, database, collection, target):
    result = (spark.table(table).filter(
        (F.col("database") == database) & (F.col("collection") == collection) &
        (F.col("destino") == target) & (F.col("status") == "SUCCESS") &
        (F.col("load_type") == "incremental"))
        .agg(F.max("watermark_final").alias("wm")).first())
    return result["wm"]


def log_result(spark, table, row):
    # Uma única linha de auditoria; não há coleta de documentos da origem.
    names = [part.strip().split()[0] for part in LOG_SCHEMA.split(",")]
    data = tuple(row.get(name) for name in names)
    spark.createDataFrame([data], schema=LOG_SCHEMA).write.format("delta").mode("append").saveAsTable(table)
