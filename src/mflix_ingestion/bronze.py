"""LOAD — Auto Loader da landing para a Bronze (Delta).

Decisões (detalhadas no README):
- Fidelidade à origem (R6/R7): o documento vai inteiro, como texto JSON, na coluna `payload`.
  Nenhum campo de negócio é renomeado ou descartado na Bronze; campo novo, campo ausente ou tipo
  divergente entre documentos não quebram a carga (schema drift absorvido).
- Rastreabilidade (R4): _ingestion_id, _ingestion_timestamp, _source_path, _load_type e
  _ingestion_date (partição), mais _source_file, _source_id e _record_hash.
- Idempotência (R3): Auto Loader com checkpoint processa cada arquivo uma única vez, e o MERGE só
  com INSERT (chave _source_id + _record_hash) ignora documentos que já existem iguais na Bronze.
  Nada é atualizado nem apagado: a tabela só cresce (append-only).
- Registros inválidos (R7): JSON sem _id não é descartado: entra com _quarantine_reason preenchido.
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import CollectionConfig, PipelineConfig
from .utils import LANDING_FILE_REGEX_SPARK

BRONZE_DDL = """
    _source_id           STRING    COMMENT '_id do documento na origem (ObjectId como texto)',
    payload              STRING    COMMENT 'documento original completo em JSON, sem transformação',
    _record_hash         STRING    COMMENT 'sha256 do payload: identifica a versão do documento',
    _collection          STRING,
    _ingestion_id        STRING    COMMENT 'UUID da execução (R4)',
    _ingestion_timestamp TIMESTAMP COMMENT 'momento UTC da gravação na Bronze (R4)',
    _source_path         STRING    COMMENT 'origem lógica: <modo>/<database>.<colecao> (R4)',
    _load_type           STRING    COMMENT 'full | incremental (R4)',
    _ingestion_date      DATE      COMMENT 'data da extração, coluna de partição (R4)',
    _source_file         STRING    COMMENT 'arquivo da landing de onde a linha veio',
    _quarantine_reason   STRING    COMMENT 'preenchido quando o registro não pôde ser interpretado'
"""

BRONZE_COLUMNS = [linha.strip().split()[0] for linha in BRONZE_DDL.strip().splitlines()]


def build_bronze_columns(df: DataFrame, collection: str, source_path_label: str) -> DataFrame:
    """Recebe linhas de texto da landing (colunas `value` e `_source_file`) e monta o schema Bronze.

    Função pura de DataFrame: é usada pelo streaming e testada em tests/test_bronze_transform.py.
    """
    nome_arquivo = F.regexp_extract("_source_file", r"[^/]+$", 0)

    def meta(grupo: int):
        return F.regexp_extract(nome_arquivo, LANDING_FILE_REGEX_SPARK, grupo)

    source_id = F.get_json_object("value", "$._id")
    return (
        df.select(
            source_id.alias("_source_id"),
            F.col("value").alias("payload"),
            F.sha2(F.col("value"), 256).alias("_record_hash"),
            F.lit(collection).alias("_collection"),
            meta(3).alias("_ingestion_id"),
            F.current_timestamp().alias("_ingestion_timestamp"),
            F.lit(source_path_label).alias("_source_path"),
            meta(4).alias("_load_type"),
            F.to_date(meta(2), "yyyyMMdd'T'HHmmss").alias("_ingestion_date"),
            F.col("_source_file"),
            F.when(source_id.isNull(), F.lit("JSON inválido ou sem _id")).alias("_quarantine_reason"),
        )
    )


def _make_batch_writer(table_fqn: str):
    """foreachBatch: deduplica o lote e faz MERGE só de inserção. Captura apenas strings
    (a função é serializada e executada no cluster)."""

    # <=> (igualdade null-safe): registros em quarentena (_source_id nulo) também são deduplicados pelo hash
    def escrever_lote(batch_df: DataFrame, batch_id: int) -> None:
        from delta.tables import DeltaTable

        lote = batch_df.dropDuplicates(["_source_id", "_record_hash"])
        (DeltaTable.forName(batch_df.sparkSession, table_fqn).alias("t")
            .merge(lote.alias("s"), "t._source_id <=> s._source_id AND t._record_hash = s._record_hash")
            .whenNotMatchedInsertAll()
            .execute())

    return escrever_lote


class BronzeLoader:
    def __init__(self, spark, cfg: PipelineConfig, log=print):
        self.spark = spark
        self.cfg = cfg
        self.log = log

    def create_table_if_not_exists(self, col: CollectionConfig) -> str:
        fqn = self.cfg.bronze_table(col)
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {fqn} ({BRONZE_DDL}) USING DELTA "
            "PARTITIONED BY (_ingestion_date) "
            f"COMMENT 'Bronze sample_mflix.{col.collection}: documento bruto + colunas de controle' "
            # R2: arquivos de tamanho adequado sem OPTIMIZE manual a cada carga
            "TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true', "
            "'delta.autoOptimize.autoCompact' = 'true')"
        )
        return fqn

    def landing_path(self, col: CollectionConfig) -> str:
        return f"{self.cfg.landing_root}/{col.collection}/"

    def checkpoint_path(self, col: CollectionConfig) -> str:
        return f"{self.cfg.checkpoint_root}/{col.collection}"

    def run(self, col: CollectionConfig) -> None:
        """Processa todos os arquivos novos da landing desta coleção e para (availableNow)."""
        fqn = self.create_table_if_not_exists(col)
        if not os.path.isdir(self.landing_path(col)):  # coleção que nunca gerou arquivo (ex.: vazia)
            self.log(f"[{col.collection}] sem arquivos na landing; nada a carregar")
            return
        stream = (
            self.spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "text")
            .option("pathGlobFilter", "*.jsonl")
            .option("cloudFiles.maxFilesPerTrigger", str(self.cfg.max_files_per_trigger))
            .load(self.landing_path(col))
            .select("value", F.col("_metadata.file_path").alias("_source_file"))
        )
        query = (
            build_bronze_columns(stream, col.collection, f"{self.cfg.source_path_label}.{col.collection}")
            .writeStream
            .foreachBatch(_make_batch_writer(fqn))
            .option("checkpointLocation", self.checkpoint_path(col))
            .trigger(availableNow=True)
            .queryName(f"bronze_{col.collection}")
            .start()
        )
        query.awaitTermination()
        self.log(f"[{col.collection}] Auto Loader concluído -> {fqn}")
