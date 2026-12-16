"""LOAD (R3, R4, R6, R7): landing (arquivos) e Bronze (Delta).

Modelo da Bronze (decisão R7): o documento é guardado **como veio** em `_raw_json` (string),
mais `_source_id`, `_row_hash` e as colunas de rastreabilidade. Não há schema a evoluir: campo
novo/ausente/tipo divergente entre documentos não quebra a carga; a Silver faz o parse com schema.
"""
import datetime
import os
from typing import Iterable, Optional

from .config import CollectionParams
from .extractor import doc_to_json

CONTROL_COLUMNS = [
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_path",
    "_load_type",
    "_ingestion_date",
]
SOURCE_PATH = "mongodb_atlas"


class LandingWriter:
    """Grava um arquivo .jsonl por coleção por execução, lote a lote (memória constante)."""

    def __init__(self, base_path: str):
        self.base_path = base_path.rstrip("/")

    def path_for(self, params: CollectionParams, ingestion_id: str) -> str:
        ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S")
        return f"{self.base_path}/{params.collection}/{params.collection}_{ts}_{ingestion_id[:8]}.jsonl"

    def write(self, batches: Iterable[list[dict]], params: CollectionParams, ingestion_id: str):
        """Retorna (caminho|None, qtd_gravada, maior_watermark). Sem dados -> não cria arquivo."""
        path, total, max_wm = None, 0, None
        f = None
        try:
            for batch in batches:
                if f is None:
                    path = self.path_for(params, ingestion_id)
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    f = open(path, "w", encoding="utf-8")
                for doc in batch:
                    f.write(doc_to_json(doc) + "\n")
                    total += 1
                    if params.campo_watermark:
                        max_wm = self._max(max_wm, doc.get(params.campo_watermark))
        finally:
            if f:
                f.close()
        return path, total, max_wm

    @staticmethod
    def _max(current: Optional[object], value: Optional[object]):
        if value is None:
            return current
        return value if current is None or value > current else current


class BronzeWriter:
    """Landing (.jsonl) -> Bronze Delta, append-only e idempotente.

    Idempotência: MERGE ... WHEN NOT MATCHED THEN INSERT por (_source_id, _row_hash).
    Reprocessar o mesmo arquivo/documento não insere nada; documento alterado entra como nova versão.
    """

    def __init__(self, spark, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.catalog = cfg["target"]["catalog"]
        self.partition_col = cfg["target"].get("partition_column", "_ingestion_date")
        self.quarantine_table = f"{self.catalog}.{cfg['schema']['quarantine_table']}"

    def table_for(self, params: CollectionParams) -> str:
        return f"{self.catalog}.{params.destino}"

    def _build(self, path: str, params: CollectionParams, ingestion_id: str):
        from pyspark.sql import functions as F

        raw = self.spark.read.text(path).withColumnRenamed("value", "_raw_json")
        return (
            raw.withColumn("_source_id", F.get_json_object("_raw_json", "$._id"))
            .withColumn("_row_hash", F.sha2("_raw_json", 256))
            .withColumn("_ingestion_id", F.lit(ingestion_id))
            .withColumn("_ingestion_timestamp", F.current_timestamp())
            .withColumn("_source_path", F.lit(SOURCE_PATH))
            .withColumn("_load_type", F.lit(params.modo_carga))
            .withColumn("_ingestion_date", F.to_date(F.current_timestamp()))
        )

    def load(self, path: str, params: CollectionParams, ingestion_id: str) -> dict:
        """Grava na Bronze e devolve contagens para a reconciliação (R8)."""
        from pyspark.sql import functions as F

        df = self._build(path, params, ingestion_id).persist()
        try:
            total = df.count()

            # R7: registros sem _source_id (JSON inválido ou sem _id) vão para quarentena, nunca descartados
            invalid = df.filter(F.col("_source_id").isNull())
            quarentena = invalid.count()
            if quarentena:
                (invalid.select(
                    F.lit(params.collection).alias("collection"),
                    "_ingestion_id", "_ingestion_timestamp",
                    F.lit("_source_id nulo ou JSON inválido").alias("motivo"),
                    "_raw_json",
                ).write.format("delta").mode("append").saveAsTable(self.quarantine_table))

            valid = df.filter(F.col("_source_id").isNotNull())
            dedup = valid.dropDuplicates(["_source_id", "_row_hash"])
            duplicados_lote = valid.count() - dedup.count()

            target = self.table_for(params)
            if not self.spark.catalog.tableExists(target):
                (dedup.limit(0).write.format("delta")
                 .partitionBy(self.partition_col).saveAsTable(target))

            dedup.createOrReplaceTempView("_bronze_incoming")
            res = self.spark.sql(
                f"MERGE INTO {target} t USING _bronze_incoming s "
                f"ON t._source_id = s._source_id AND t._row_hash = s._row_hash "
                f"WHEN NOT MATCHED THEN INSERT *"
            ).first()
            inseridos = int(res["num_inserted_rows"]) if res is not None else 0
            ignorados = dedup.count() - inseridos
            return {
                "total": total,
                "inseridos": inseridos,
                "ignorados": ignorados,
                "quarentena": quarentena,
                "duplicados_lote": duplicados_lote,
            }
        finally:
            df.unpersist()
