"""CONTROL — reconciliação e validações de qualidade (R8), executadas após cada carga Bronze.

Por execução:
    origem (qtd_lida_origem) x landing (linhas nos arquivos) -> devem ser iguais (limiar 0)
    landing x Bronze: inseridas + já existentes = landing (o resto é deduplicação esperada)
    _source_id nulo e _source_id duplicado dentro do lote -> devem ser zero
Acumulada:
    count_documents na origem x _source_id distintos na Bronze -> divergência até o limiar configurado

Regra de status:
    FAILED  : origem x landing divergente (perda de dado na extração)
    PARTIAL : _source_id nulo, duplicidade no lote ou divergência acumulada acima do limiar
    SUCCESS : todas as validações dentro do limite
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import CollectionConfig, PipelineConfig


@dataclass
class ResultadoQualidade:
    status: str
    metricas: dict
    problemas: List[str] = field(default_factory=list)

    @property
    def mensagem(self):
        return "; ".join(self.problemas) or None


def metricas_lote(landing_df: DataFrame) -> dict:
    """Métricas de um lote da landing (coluna `value`). Uma única passada agregada sobre os dados."""
    ids = landing_df.select(F.get_json_object("value", "$._id").alias("id"))
    linha = ids.agg(
        F.count(F.lit(1)).alias("total"),
        F.count("id").alias("com_id"),
        F.countDistinct("id").alias("distintos"),
    ).first()
    total, com_id, distintos = int(linha["total"]), int(linha["com_id"]), int(linha["distintos"])
    return {
        "qtd_landing": total,
        "qtd_source_id_nulo": total - com_id,
        "pct_source_id_nulo": round((total - com_id) / total * 100, 4) if total else 0.0,
        "qtd_duplicados_lote": com_id - distintos,
    }


def avaliar(metricas: dict, qtd_lida_origem: int, limiar_pct: float) -> ResultadoQualidade:
    """Regra de status pura (sem Spark), testada em tests/test_quality.py."""
    problemas, status = [], "SUCCESS"
    if metricas["qtd_landing"] != qtd_lida_origem:
        problemas.append(f"origem x landing divergente: {qtd_lida_origem} lidos, {metricas['qtd_landing']} na landing")
        status = "FAILED"
    if metricas.get("qtd_source_id_nulo", 0) > 0:
        problemas.append(f"{metricas['qtd_source_id_nulo']} registros sem _source_id (em quarentena na Bronze)")
    if metricas.get("qtd_duplicados_lote", 0) > 0:
        problemas.append(f"{metricas['qtd_duplicados_lote']} _source_id duplicados no mesmo lote")
    div = metricas.get("divergencia_acumulada_pct")
    if div is not None and div > limiar_pct:
        problemas.append(f"divergência acumulada {div:.2f}% acima do limiar de {limiar_pct}%")
    if problemas and status != "FAILED":
        status = "PARTIAL"
    return ResultadoQualidade(status, metricas, problemas)


class Reconciler:
    def __init__(self, spark, cfg: PipelineConfig):
        self.spark = spark
        self.cfg = cfg

    def _landing_glob(self, col: CollectionConfig, ingestion_id: str) -> str:
        return f"{self.cfg.landing_root}/{col.collection}/*_{ingestion_id}_*.jsonl"

    def reconciliar(self, col: CollectionConfig, pendente) -> ResultadoQualidade:
        ingestion_id = pendente["_ingestion_id"]
        arquivos = pendente["arquivos_landing"] or []
        if arquivos and all(os.path.exists(a) for a in arquivos):
            m = metricas_lote(self.spark.read.text(arquivos))
        else:  # execução sem documentos (ex.: incremental sem novidades, coleção vazia)
            m = {"qtd_landing": 0, "qtd_source_id_nulo": 0, "pct_source_id_nulo": 0.0, "qtd_duplicados_lote": 0}

        bronze = self.spark.table(self.cfg.bronze_table(col))
        gravados = bronze.where(F.col("_ingestion_id") == ingestion_id).count()
        acumulado = bronze.where(F.col("_source_id").isNotNull()).select("_source_id").distinct().count()
        total_origem = pendente["qtd_total_origem"]
        divergencia = (abs(total_origem - acumulado) / total_origem * 100) if total_origem else 0.0

        m.update({
            "qtd_gravada_destino": int(gravados),
            "qtd_duplicados_ignorados": int(m["qtd_landing"] - gravados),
            "qtd_acumulada_destino": int(acumulado),
            "divergencia_acumulada_pct": round(float(divergencia), 4),
        })
        return avaliar(m, int(pendente["qtd_lida_origem"]), self.cfg.limiar_divergencia_pct)



# ---------------------------------------------------------------------------------------------
# Schema drift (R7): a Bronze guarda o JSON bruto, então nenhum campo novo quebra a carga.
# Para o drift não passar despercebido, a cada execução o schema do lote é inferido com
# schema_of_json_agg (mesma função do MongoReader da aula) e persistido em control_schema_history,
# com os campos de primeiro nível que apareceram ou sumiram em relação à execução anterior.
# ---------------------------------------------------------------------------------------------
SCHEMA_HISTORY_DDL = """
    collection        STRING,
    _ingestion_id     STRING,
    registrado_em     TIMESTAMP,
    qtd_campos        INT,
    campos            ARRAY<STRING>,
    campos_novos      ARRAY<STRING>  COMMENT 'presentes neste lote e ausentes no schema anterior',
    campos_ausentes   ARRAY<STRING>  COMMENT 'presentes no schema anterior e ausentes neste lote',
    schema_ddl        STRING         COMMENT 'schema inferido do lote (schema_of_json_agg)'
"""


def diff_campos(anteriores, atuais):
    """Retorna (novos, ausentes). Sem histórico anterior, nada é considerado novo."""
    if anteriores is None:
        return [], []
    a, b = set(anteriores), set(atuais)
    return sorted(b - a), sorted(a - b)


class SchemaTracker:
    def __init__(self, spark, cfg: PipelineConfig):
        self.spark = spark
        self.table = f"{cfg.catalog}.{cfg.bronze_schema}.control_schema_history"
        self.cfg = cfg

    def create_if_not_exists(self):
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.table} ({SCHEMA_HISTORY_DDL}) USING DELTA "
                       "COMMENT 'Schema inferido por execução: detecção de schema drift'")

    def registrar(self, col: CollectionConfig, ingestion_id: str):
        """Registra o schema do que entrou na Bronze nesta execução. Retorna (novos, ausentes) ou None."""
        bronze = self.cfg.bronze_table(col)
        ddl = self.spark.sql(
            f"SELECT schema_of_json_agg(payload) AS s FROM {bronze} "
            "WHERE _ingestion_id = :id AND _quarantine_reason IS NULL", args={"id": ingestion_id},
        ).first()["s"]
        if not ddl:  # nada novo entrou (ex.: incremental sem novidades)
            return None
        campos = sorted(self.spark.range(1).select(F.from_json(F.lit("{}"), ddl).alias("s"))
                        .schema["s"].dataType.fieldNames())
        anterior = self.spark.sql(
            f"SELECT campos FROM {self.table} WHERE collection = :c ORDER BY registrado_em DESC LIMIT 1",
            args={"c": col.collection},
        ).first()
        novos, ausentes = diff_campos(anterior["campos"] if anterior else None, campos)
        self.spark.sql(
            f"INSERT INTO {self.table} SELECT :c, :id, current_timestamp(), :n, "
            "from_json(:campos, 'ARRAY<STRING>'), from_json(:novos, 'ARRAY<STRING>'), "
            "from_json(:ausentes, 'ARRAY<STRING>'), :ddl",
            args={"c": col.collection, "id": ingestion_id, "n": len(campos), "campos": json.dumps(campos),
                  "novos": json.dumps(novos), "ausentes": json.dumps(ausentes), "ddl": ddl},
        )
        return novos, ausentes
