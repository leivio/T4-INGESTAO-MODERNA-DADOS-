"""CONTROL — tabela control_ingestion_log (R5) e watermark persistida (R3).

Ciclo de vida de uma linha (uma por coleção por execução):
    EXTRACTED  -> extração terminou, arquivos na landing, Bronze ainda não processou
    SUCCESS    -> Bronze gravada e reconciliação dentro do limiar
    PARTIAL    -> Bronze gravada, mas alguma validação de qualidade passou do limiar
    FAILED     -> erro na extração ou na carga Bronze

A watermark só avança com linhas SUCCESS/PARTIAL (dado efetivamente na Bronze). Se a Bronze falhar,
a próxima extração relê a partir da watermark anterior e a deduplicação por hash evita duplicatas.
"""

from __future__ import annotations

from typing import Iterable, List, Optional

from pyspark.sql.functions import col

from .extractor import ExtractionResult

STATUS_FINAIS = ("SUCCESS", "PARTIAL", "FAILED")

CONTROL_DDL = """
    _ingestion_id             STRING    COMMENT 'UUID da execução (run id)',
    job_run_id                STRING    COMMENT 'run id do Databricks Job, quando executado por Job',
    collection                STRING,
    load_type                 STRING    COMMENT 'full | incremental',
    source_mode               STRING    COMMENT 'mongodb | arquivo',
    watermark_campo           STRING,
    watermark_inicial         STRING,
    watermark_final           STRING,
    qtd_lida_origem           BIGINT    COMMENT 'documentos lidos da origem nesta execução',
    qtd_total_origem          BIGINT    COMMENT 'count_documents da coleção na origem (reconciliação acumulada)',
    qtd_landing               BIGINT    COMMENT 'linhas nos arquivos da landing desta execução',
    qtd_gravada_destino       BIGINT    COMMENT 'linhas inseridas na Bronze por esta execução',
    qtd_duplicados_ignorados  BIGINT    COMMENT 'linhas que já existiam na Bronze (mesmo _source_id e hash)',
    qtd_duplicados_lote       BIGINT    COMMENT '_source_id repetido dentro do mesmo lote',
    qtd_source_id_nulo        BIGINT,
    pct_source_id_nulo        DOUBLE,
    qtd_acumulada_destino     BIGINT    COMMENT '_source_id distintos na Bronze após a carga',
    divergencia_acumulada_pct DOUBLE,
    arquivos_landing          ARRAY<STRING>,
    start_time                TIMESTAMP,
    end_time                  TIMESTAMP,
    duracao_seg               DOUBLE,
    status                    STRING    COMMENT 'EXTRACTED | SUCCESS | PARTIAL | FAILED',
    mensagem_erro             STRING
"""


class ControlLog:
    def __init__(self, spark, table_fqn: str):
        self.spark = spark
        self.table = table_fqn

    def create_if_not_exists(self) -> None:
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({CONTROL_DDL}) USING DELTA "
                       "COMMENT 'Log de execuções da ingestão sample_mflix -> Bronze'")

    def last_watermark(self, collection: str) -> Optional[str]:
        """Maior watermark de uma carga que chegou à Bronze (SUCCESS ou PARTIAL)."""
        linha = self.spark.sql(
            f"SELECT MAX(watermark_final) AS wm FROM {self.table} "
            "WHERE collection = :c AND status IN ('SUCCESS', 'PARTIAL') AND watermark_final IS NOT NULL",
            args={"c": collection},
        ).first()
        return linha["wm"] if linha else None

    def register_extraction(self, r: ExtractionResult) -> None:
        linha = {
            "_ingestion_id": r.ingestion_id, "job_run_id": r.job_run_id, "collection": r.collection,
            "load_type": r.load_type, "source_mode": r.source_mode, "watermark_campo": r.watermark_campo,
            "watermark_inicial": r.watermark_inicial, "watermark_final": r.watermark_final,
            "qtd_lida_origem": r.qtd_lida_origem, "qtd_total_origem": r.qtd_total_origem,
            "qtd_landing": None, "qtd_gravada_destino": None, "qtd_duplicados_ignorados": None,
            "qtd_duplicados_lote": None, "qtd_source_id_nulo": None, "pct_source_id_nulo": None,
            "qtd_acumulada_destino": None, "divergencia_acumulada_pct": None,
            "arquivos_landing": r.arquivos, "start_time": r.start_time, "end_time": r.end_time,
            "duracao_seg": (r.end_time - r.start_time).total_seconds() if r.end_time else None,
            "status": r.status, "mensagem_erro": r.mensagem_erro,
        }
        schema = self.spark.table(self.table).schema
        self.spark.createDataFrame([linha], schema=schema).write.mode("append").saveAsTable(self.table)

    def pending(self, collections: Iterable[str]) -> List:
        """Extrações aguardando a Bronze. Tabela de controle é pequena: collect() aqui é seguro."""
        nomes = list(collections)
        if not nomes:
            return []
        return (self.spark.table(self.table)
                .where("status = 'EXTRACTED'")
                .where(col("collection").isin(nomes))
                .orderBy("start_time")
                .collect())

    def finalize(self, ingestion_id: str, collection: str, status: str, metricas: dict,
                 mensagem: Optional[str] = None) -> None:
        if status not in STATUS_FINAIS:
            raise ValueError(f"status inválido: {status}")
        sets = ", ".join(f"{k} = :{k}" for k in metricas)
        self.spark.sql(
            f"UPDATE {self.table} SET {sets}{', ' if sets else ''}"
            "status = :status, mensagem_erro = CAST(:mensagem AS STRING), end_time = current_timestamp(), "
            "duracao_seg = (unix_millis(current_timestamp()) - unix_millis(start_time)) / 1000.0 "
            "WHERE _ingestion_id = :id AND collection = :col",
            args={**metricas, "status": status, "mensagem": mensagem, "id": ingestion_id, "col": collection},
        )
