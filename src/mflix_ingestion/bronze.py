"""LOAD - Landing (JSONL) -> Bronze (Delta) com Auto Loader (R3, R4, R6, R7).

Decisões:
* Auto Loader (cloudFiles) com trigger availableNow: processa apenas arquivos
  novos (checkpoint = exactly-once por arquivo) e encerra -> roda como job batch.
* Schema: inferido uma vez e PERSISTIDO em schemaLocation; schemaEvolutionMode
  = "rescue": o schema não muda sozinho e o stream nunca falha por drift.
  Campo novo / tipo divergente vai para a coluna `_rescued_data` (JSON) - nada
  é descartado silenciosamente (R7).
* Idempotência: MERGE *insert-only* por (_source_id, _record_hash). Nenhuma
  linha existente é alterada ou removida -> semântica append-only preservada;
  reprocessar o mesmo dado (reexecução, full load repetido, retry) não duplica.
  Versão nova de um documento (hash diferente) entra como nova linha (histórico).
* Rastreabilidade (R4): _ingestion_id, _load_type e _ingestion_date vêm do
  caminho do arquivo (gravado pelo extrator), não do relógio do job Bronze.
"""
from __future__ import annotations

from .config import CollectionConfig, PipelineConfig

# <...>/<YYYY-MM-DD>/<uuid>__<full|incremental>/part-00000.jsonl
PATH_REGEX = r"/(\d{4}-\d{2}-\d{2})/([0-9a-fA-F-]{36})__(full|incremental)/[^/]+$"
CONTROL_COLUMNS = (
    "_source_id", "_ingestion_id", "_ingestion_timestamp", "_source_path", "_load_type",
    "_ingestion_date", "_source_database", "_source_collection", "_source_file", "_record_hash",
)
PARTITION_COLUMN = "_ingestion_date"


def _make_merge_batch(target_table: str, table_properties: dict):
    """Cria a função do foreachBatch.

    Autocontida (imports dentro do corpo): em Serverless/Spark Connect a função é
    serializada e executada no servidor, que não enxerga o pacote do repositório.
    """
    props = dict(table_properties or {})

    def merge_batch(batch_df, batch_id: int) -> None:
        from delta.tables import DeltaTable

        spark = batch_df.sparkSession
        df = batch_df.dropDuplicates(["_source_id", "_record_hash"])
        if not spark.catalog.tableExists(target_table):
            (df.write.format("delta").mode("append")
               .partitionBy("_ingestion_date").saveAsTable(target_table))
            if props:
                kv = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
                spark.sql(f"ALTER TABLE {target_table} SET TBLPROPERTIES ({kv})")
            return
        try:  # permite colunas novas (ex.: após reset do schemaLocation)
            spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
        except Exception:  # noqa: BLE001 - conf bloqueada em alguns ambientes
            pass
        (DeltaTable.forName(spark, target_table).alias("t")
         .merge(df.alias("s"),
                "t._source_id = s._source_id AND t._record_hash = s._record_hash")
         .whenNotMatchedInsertAll()
         .execute())

    return merge_batch


class BronzeLoader:
    def __init__(self, spark, config: PipelineConfig) -> None:
        self.spark = spark
        self.cfg = config

    def build_stream(self, cc: CollectionConfig):
        from pyspark.sql import functions as F

        opts = self.cfg.bronze
        raw = (self.spark.readStream.format("cloudFiles")
               .option("cloudFiles.format", "json")
               .option("cloudFiles.schemaLocation", self.cfg.schema_path(cc))
               .option("cloudFiles.inferColumnTypes", "true")
               .option("cloudFiles.schemaEvolutionMode", "rescue")
               .option("cloudFiles.schemaHints", "_id STRING")
               .option("cloudFiles.maxFilesPerTrigger", str(opts.get("max_files_per_trigger", 100)))
               .option("pathGlobFilter", "*.jsonl")
               .load(self.cfg.landing_collection_path(cc)))

        business_cols = [c for c in raw.columns if c != "_rescued_data"]
        biz_json = F.to_json(F.struct(*[F.col(f"`{c}`") for c in business_cols]))
        if "_rescued_data" in raw.columns:
            # _rescued_data inclui _file_path: removido do hash para que o mesmo
            # documento em outro arquivo gere o mesmo hash
            rescued = F.expr("to_json(map_filter(from_json(_rescued_data, 'map<string,string>'), "
                             "(k, v) -> k != '_file_path'))")
        else:
            rescued = F.lit("")
        file_path = F.col("_metadata.file_path")

        return (raw
                .withColumn("_source_id", F.col("_id").cast("string"))
                .withColumn("_ingestion_id", F.regexp_extract(file_path, PATH_REGEX, 2))
                .withColumn("_ingestion_timestamp", F.current_timestamp())
                .withColumn("_source_path", F.lit(self.cfg.source_path))
                .withColumn("_load_type", F.regexp_extract(file_path, PATH_REGEX, 3))
                .withColumn("_ingestion_date",
                            F.to_date(F.regexp_extract(file_path, PATH_REGEX, 1)))
                .withColumn("_source_database", F.lit(cc.database))
                .withColumn("_source_collection", F.lit(cc.collection))
                .withColumn("_source_file", file_path)
                .withColumn("_record_hash",
                            F.sha2(F.concat_ws("||", biz_json, F.coalesce(rescued, F.lit(""))), 256)))

    def load(self, cc: CollectionConfig) -> None:
        """Processa todos os arquivos pendentes da coleção e encerra (availableNow)."""
        stream = self.build_stream(cc)
        name = f"bronze_{cc.database}_{cc.collection}"
        writer = (stream.writeStream
                  .queryName(name)
                  .option("checkpointLocation", self.cfg.checkpoint_path(cc))
                  .foreachBatch(_make_merge_batch(cc.destino, self.cfg.bronze.get("table_properties")))
                  .trigger(availableNow=True))
        try:
            query = writer.start()
        except Exception as exc:  # noqa: BLE001
            # Notebooks Serverless: após restartPython o listener de progresso do
            # notebook pode falhar ("Failed to reconnect streaming listener"). O erro
            # ocorre no callback de início - a query pode já estar rodando.
            if "streaming listener" not in str(exc).lower():
                raise
            query = next((q for q in self.spark.streams.active if q.name == name), None)
            if query is None:
                # já terminou ou não iniciou: reexecutar é seguro (checkpoint = exactly-once)
                query = writer.start()
        query.awaitTermination()
        exc = query.exception()
        if exc is not None:
            raise RuntimeError(f"Stream Bronze {cc.collection} falhou: {exc}")
