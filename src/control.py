"""CONTROL (R3, R5): watermark persistida e control_ingestion_log (Delta)."""
import datetime
from dataclasses import dataclass, asdict
from typing import Optional

LOG_COLUMNS = [
    "_ingestion_id", "collection", "load_type",
    "watermark_inicial", "watermark_final",
    "qtd_lida_origem", "qtd_gravada_destino",
    "start_time", "end_time", "duracao_seg",
    "status", "mensagem_erro",
    "qtd_ignorada_duplicada", "qtd_quarentena",     # extras: reconciliação da idempotência
]

LOG_DDL_COLUMNS = """
    _ingestion_id STRING, collection STRING, load_type STRING,
    watermark_inicial STRING, watermark_final STRING,
    qtd_lida_origem BIGINT, qtd_gravada_destino BIGINT,
    start_time TIMESTAMP, end_time TIMESTAMP, duracao_seg DOUBLE,
    status STRING, mensagem_erro STRING,
    qtd_ignorada_duplicada BIGINT, qtd_quarentena BIGINT
"""


@dataclass
class RunLog:
    _ingestion_id: str
    collection: str
    load_type: str
    watermark_inicial: Optional[str] = None
    watermark_final: Optional[str] = None
    qtd_lida_origem: int = 0
    qtd_gravada_destino: int = 0
    start_time: Optional[datetime.datetime] = None
    end_time: Optional[datetime.datetime] = None
    duracao_seg: Optional[float] = None
    status: str = "FAILED"            # SUCCESS | FAILED | PARTIAL
    mensagem_erro: Optional[str] = None
    qtd_ignorada_duplicada: int = 0
    qtd_quarentena: int = 0


class DeltaControl:
    """Tabela de controle em Delta (Unity Catalog). Fonte de verdade das execuções."""

    def __init__(self, spark, cfg: dict):
        t = cfg["target"]
        self.spark = spark
        self.table = f"{t['catalog']}.{t['bronze_schema']}.{t['control_table']}"

    def ensure_table(self) -> None:
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({LOG_DDL_COLUMNS}) USING DELTA")

    def get_last_watermark(self, collection: str) -> Optional[str]:
        """Último watermark_final de execução SUCCESS (watermark só avança em sucesso)."""
        row = self.spark.sql(
            f"SELECT watermark_final FROM {self.table} "
            f"WHERE collection = '{collection}' AND status = 'SUCCESS' AND watermark_final IS NOT NULL "
            f"ORDER BY end_time DESC LIMIT 1"
        ).first()
        return row[0] if row else None

    def write_run_log(self, log: RunLog) -> None:
        df = self.spark.createDataFrame([asdict(log)], schema=LOG_DDL_COLUMNS.replace("\n", " "))
        df.select(*LOG_COLUMNS).write.format("delta").mode("append").saveAsTable(self.table)
