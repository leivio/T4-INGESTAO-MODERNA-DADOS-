"""CONTROL - tabela de controle de execuções (R5) e watermark persistida (R3).

A control_ingestion_log é a fonte de verdade da pipeline:
  * "o que foi carregado, quando, por qual execução e com qual resultado?"
  * a watermark da próxima execução incremental = watermark_final da última
    execução SUCCESS/PARTIAL da coleção (não existe outro arquivo de estado).
"""
from __future__ import annotations

import datetime as dt
from dataclasses import asdict, dataclass, fields

CONTROL_COLUMNS_DDL = """
    _ingestion_id              STRING    NOT NULL COMMENT 'UUID da execução (run id)',
    pipeline                   STRING    COMMENT 'nome da pipeline',
    database                   STRING    COMMENT 'database de origem',
    collection                 STRING    NOT NULL COMMENT 'coleção de origem',
    load_type                  STRING    COMMENT 'full | incremental (efetivo)',
    campo_watermark            STRING,
    watermark_inicial          STRING    COMMENT 'valor do campo watermark antes da execução',
    watermark_inicial_id       STRING    COMMENT '_id de desempate da watermark inicial',
    watermark_final            STRING    COMMENT 'valor do campo watermark após a execução',
    watermark_final_id         STRING,
    qtd_lida_origem            BIGINT,
    qtd_gravada_destino        BIGINT    COMMENT 'linhas novas na Bronze com este _ingestion_id',
    qtd_ignorada_idempotencia  BIGINT    COMMENT 'linhas do lote que já existiam idênticas',
    qtd_ausente_destino        BIGINT    COMMENT '_source_id do lote não encontrados na Bronze',
    qtd_duplicada_lote         BIGINT,
    qtd_nulos_source_id        BIGINT,
    pct_nulos_source_id        DOUBLE,
    qtd_total_origem           BIGINT,
    qtd_total_destino          BIGINT,
    divergencia_lote_pct       DOUBLE,
    divergencia_acumulada_pct  DOUBLE,
    qtd_arquivos_landing       INT,
    landing_path               STRING,
    destino                    STRING,
    start_time                 TIMESTAMP,
    end_time                   TIMESTAMP,
    duracao_seg                DOUBLE,
    status                     STRING    NOT NULL COMMENT 'SUCCESS | FAILED | PARTIAL',
    mensagem_erro              STRING,
    _ingestion_date            DATE
"""


@dataclass
class RunRecord:
    _ingestion_id: str
    pipeline: str
    database: str
    collection: str
    load_type: str | None = None
    campo_watermark: str | None = None
    watermark_inicial: str | None = None
    watermark_inicial_id: str | None = None
    watermark_final: str | None = None
    watermark_final_id: str | None = None
    qtd_lida_origem: int | None = None
    qtd_gravada_destino: int | None = None
    qtd_ignorada_idempotencia: int | None = None
    qtd_ausente_destino: int | None = None
    qtd_duplicada_lote: int | None = None
    qtd_nulos_source_id: int | None = None
    pct_nulos_source_id: float | None = None
    qtd_total_origem: int | None = None
    qtd_total_destino: int | None = None
    divergencia_lote_pct: float | None = None
    divergencia_acumulada_pct: float | None = None
    qtd_arquivos_landing: int | None = None
    landing_path: str | None = None
    destino: str | None = None
    start_time: dt.datetime | None = None
    end_time: dt.datetime | None = None
    duracao_seg: float | None = None
    status: str = "FAILED"
    mensagem_erro: str | None = None
    _ingestion_date: dt.date | None = None

    def apply_metrics(self, metrics: dict) -> "RunRecord":
        names = {f.name for f in fields(self)}
        for k, v in metrics.items():
            if k in names:
                setattr(self, k, v)
        return self

    def finish(self, status: str, end_time: dt.datetime, mensagem: str | None = None) -> "RunRecord":
        self.status = status
        self.end_time = end_time
        self.mensagem_erro = mensagem
        if self.start_time:
            self.duracao_seg = round((end_time - self.start_time).total_seconds(), 3)
        if self._ingestion_date is None and self.start_time:
            self._ingestion_date = self.start_time.date()
        return self

    def as_tuple(self) -> tuple:
        float_cols = {"pct_nulos_source_id", "divergencia_lote_pct",
                      "divergencia_acumulada_pct", "duracao_seg"}
        values = []
        for k, v in asdict(self).items():
            if v is not None and k.startswith("qtd_"):
                v = int(v)
            elif v is not None and k in float_cols:
                v = float(v)
            values.append(v)
        return tuple(values)


def _spark_schema_ddl() -> str:
    """DDL do DataFrame (sem NOT NULL/COMMENT) na mesma ordem do RunRecord."""
    lines = [ln.strip().rstrip(",") for ln in CONTROL_COLUMNS_DDL.strip().splitlines()]
    cols = []
    for ln in lines:
        parts = ln.split()
        cols.append(f"{parts[0]} {parts[1]}")
    return ", ".join(cols)


class ControlLog:
    def __init__(self, spark, table_name: str) -> None:
        self.spark = spark
        self.table = table_name

    def ensure_table(self) -> None:
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.table} ({CONTROL_COLUMNS_DDL}) USING DELTA "
            "COMMENT 'Log de execuções da ingestão sample_mflix -> Bronze (R5)'"
        )

    def append(self, record: RunRecord) -> None:
        df = self.spark.createDataFrame([record.as_tuple()], schema=_spark_schema_ddl())
        df.write.format("delta").mode("append").saveAsTable(self.table)

    def last_watermark(self, database: str, collection: str) -> tuple[str | None, str | None] | None:
        """Watermark da última execução bem-sucedida. limit(1).first(): traz no
        máximo 1 linha ao driver (exceção justificada ao 'sem collect')."""
        from pyspark.sql import functions as F

        row = (self.spark.table(self.table)
               .where((F.col("database") == database) & (F.col("collection") == collection)
                      & F.col("status").isin("SUCCESS", "PARTIAL")
                      & (F.col("watermark_final").isNotNull() | F.col("watermark_final_id").isNotNull()))
               .orderBy(F.col("end_time").desc())
               .select("watermark_final", "watermark_final_id")
               .limit(1).first())
        return None if row is None else (row["watermark_final"], row["watermark_final_id"])

    def is_logged(self, run_id: str, collection: str) -> bool:
        from pyspark.sql import functions as F

        return (self.spark.table(self.table)
                .where((F.col("_ingestion_id") == run_id) & (F.col("collection") == collection))
                .limit(1).count()) > 0
