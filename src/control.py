from datetime import datetime, timezone
import uuid
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CONTROL_LOG_SCHEMA = StructType([
    StructField("_ingestion_id", StringType(), False),
    StructField("collection", StringType(), False),
    StructField("load_type", StringType(), False),
    StructField("watermark_inicial", StringType(), True),
    StructField("watermark_final", StringType(), True),
    StructField("qtd_lida_origem", LongType(), True),
    StructField("qtd_gravada_destino", LongType(), True),
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), True),
    StructField("duracao_seg", DoubleType(), True),
    StructField("status", StringType(), False),
    StructField("mensagem_erro", StringType(), True),
])


def generate_run_id() -> str:
    return str(uuid.uuid4())


def attach_lineage_columns(
    df: DataFrame,
    ingestion_id: str,
    source_path: str,
    load_type: str,
    ingestion_date: Optional[str] = None,
) -> DataFrame:
    """Adiciona colunas de rastreabilidade técnica preservando colunas de negócio."""
    run_ts = datetime.now(timezone.utc)
    partition_date = ingestion_date or run_ts.strftime("%Y-%m-%d")

    return (
        df.withColumn("_ingestion_id", F.lit(ingestion_id))
        .withColumn("_ingestion_timestamp", F.lit(run_ts).cast(TimestampType()))
        .withColumn("_source_path", F.lit(source_path))
        .withColumn("_load_type", F.lit(load_type))
        .withColumn("_ingestion_date", F.lit(partition_date))
    )


def get_last_watermark(
    spark: SparkSession,
    collection: str,
    control_table: str = "bronze.control_ingestion_log",
) -> Optional[str]:
    """Recupera o último watermark_final bem-sucedido da coleção."""
    if not spark.catalog.tableExists(control_table):
        return None

    row = (
        spark.table(control_table)
        .filter(
            (F.col("collection") == collection)
           & (F.col("status") == "SUCCESS")
            & (F.col("watermark_final").isNotNull())
        )
        .orderBy(F.col("end_time").desc_nulls_last(), F.col("start_time").desc())
        .select("watermark_final")
        .limit(1)
        .collect()
    )
    return row[0]["watermark_final"] if row else None


def compute_next_watermark(
    df: DataFrame,
    watermark_col: Optional[str],
    previous_watermark: Optional[str],
) -> Optional[str]:
    """Calcula o novo watermark máximo observado no lote atual."""
    if not watermark_col or watermark_col not in df.columns:
        return previous_watermark

    agg_row = df.agg(F.max(F.col(watermark_col).cast("string")).alias("max_wm")).collect()
    current_max = agg_row[0]["max_wm"] if agg_row else None

    if current_max is None:
        return previous_watermark
    if previous_watermark is None:
        return str(current_max)
    return str(max(str(previous_watermark), str(current_max)))


def quarantine_invalid_records(
    df: DataFrame,
    key_col: str = "_source_id",
    rescue_col: str = "_rescued_data",
    reason_col: str = "_quarantine_reason",
):
    """Separa registros inválidos/sem chave sem descartá-los silenciosamente."""
    has_rescue = rescue_col in df.columns
    key_missing = F.col(key_col).isNull() if key_col in df.columns else F.lit(True)
    rescued_present = (
        F.col(rescue_col).isNotNull() & (F.trim(F.col(rescue_col)) != "")
        if has_rescue
        else F.lit(False)
    )

    is_invalid = key_missing | rescued_present

    reason_expr = (
        F.when(key_missing & rescued_present, F.lit("NULL_KEY_AND_RESCUED_DATA"))
        .when(key_missing, F.lit("NULL_SOURCE_ID"))
        .otherwise(F.lit("SCHEMA_RESCUED_DATA"))
    )

    valid_df = df.filter(~is_invalid)
    quarantine_df = df.filter(is_invalid).withColumn(reason_col, reason_expr)
    return valid_df, quarantine_df


def write_ingestion_log(
    spark: SparkSession,
    ingestion_id: str,
    collection: str,
    load_type: str,
    start_time: datetime,
    end_time: datetime,
    status: str,
    watermark_inicial: Optional[str] = None,
    watermark_final: Optional[str] = None,
    qtd_lida_origem: Optional[int] = None,
    qtd_gravada_destino: Optional[int] = None,
    mensagem_erro: Optional[str] = None,
    control_table: str = "bronze.control_ingestion_log",
) -> None:
    """Persiste o registro de auditoria da execução na tabela de controle."""
    duration = round((end_time - start_time).total_seconds(), 3)
    safe_error = mensagem_erro[:2000] if mensagem_erro else None
    parts = control_table.split(".")
    if len(parts) >= 2:
        schema_prefix = ".".join(parts[:-1])
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_prefix}")
    log_df = spark.createDataFrame(
        [
            (
                ingestion_id,
                collection,
                load_type,
                str(watermark_inicial) if watermark_inicial is not None else None,
                str(watermark_final) if watermark_final is not None else None,
                int(qtd_lida_origem) if qtd_lida_origem is not None else None,
                int(qtd_gravada_destino) if qtd_gravada_destino is not None else None,
                start_time,
                end_time,
                float(duration),
                status,
                safe_error,
            )
        ],
        schema=CONTROL_LOG_SCHEMA,
    )

    (
        log_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(control_table)
    )