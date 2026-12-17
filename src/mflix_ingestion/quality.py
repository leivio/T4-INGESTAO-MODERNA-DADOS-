"""Reconciliação e qualidade (R8).

Métricas calculadas por lote (execução x coleção):
  qtd_lida_origem          documentos lidos do MongoDB (contador do extrator)
  qtd_landing              linhas efetivamente gravadas nos arquivos da landing
  qtd_gravada_destino      linhas NOVAS na Bronze com _ingestion_id = run
  qtd_ignorada_idempotencia  linhas do lote que já existiam idênticas na Bronze
  qtd_ausente_destino      _source_id do lote que NÃO estão na Bronze (perda real)
  qtd_nulos_source_id / pct_nulos_source_id
  qtd_duplicada_lote       _source_id repetido dentro do mesmo lote
  qtd_total_origem         count_documents({}) na origem no momento da extração
  qtd_total_destino        count(distinct _source_id) acumulado na Bronze

decide_status() é pura (testável sem Spark).
"""
from __future__ import annotations

from dataclasses import dataclass

SUCCESS, PARTIAL, FAILED = "SUCCESS", "PARTIAL", "FAILED"


@dataclass(frozen=True)
class QualityThresholds:
    limiar_partial_pct: float = 0.0
    limiar_failed_pct: float = 1.0
    limiar_acumulado_pct: float = 0.5

    @classmethod
    def from_config(cls, cfg: dict) -> "QualityThresholds":
        return cls(
            float(cfg.get("limiar_partial_pct", 0.0)),
            float(cfg.get("limiar_failed_pct", 1.0)),
            float(cfg.get("limiar_acumulado_pct", 0.5)),
        )


def pct(part: float, total: float) -> float:
    return 0.0 if not total else round(100.0 * float(part) / float(total), 4)


def derive_metrics(m: dict) -> dict:
    """Completa as métricas derivadas a partir das contagens brutas."""
    lida = int(m.get("qtd_lida_origem", 0) or 0)
    landing = int(m.get("qtd_landing", lida) or 0)
    gravada = int(m.get("qtd_gravada_destino", 0) or 0)
    ausente = int(m.get("qtd_ausente_destino", 0) or 0)
    total_o = int(m.get("qtd_total_origem", 0) or 0)
    total_d = int(m.get("qtd_total_destino", 0) or 0)
    out = dict(m)
    out["qtd_ignorada_idempotencia"] = max(0, landing - gravada)
    out["pct_nulos_source_id"] = pct(m.get("qtd_nulos_source_id", 0) or 0, landing)
    out["divergencia_lote_pct"] = pct(ausente + abs(lida - landing), lida)
    out["divergencia_acumulada_pct"] = pct(abs(total_o - total_d), total_o)
    return out


def decide_status(m: dict, th: QualityThresholds) -> tuple[str, list[str]]:
    """Aplica as regras de qualidade e retorna (status, mensagens)."""
    msgs: list[str] = []
    status = SUCCESS

    def worsen(new: str, msg: str) -> None:
        nonlocal status
        msgs.append(f"[{new}] {msg}")
        order = {SUCCESS: 0, PARTIAL: 1, FAILED: 2}
        if order[new] > order[status]:
            status = new

    nulos = int(m.get("qtd_nulos_source_id", 0) or 0)
    if nulos > 0:
        worsen(FAILED, f"{nulos} registro(s) com _source_id nulo")

    div = float(m.get("divergencia_lote_pct", 0.0) or 0.0)
    if div > th.limiar_failed_pct:
        worsen(FAILED, f"divergência origem x destino no lote {div}% > {th.limiar_failed_pct}%")
    elif div > th.limiar_partial_pct:
        worsen(PARTIAL, f"divergência origem x destino no lote {div}% > {th.limiar_partial_pct}%")

    dups = int(m.get("qtd_duplicada_lote", 0) or 0)
    if dups > 0:
        worsen(PARTIAL, f"{dups} _source_id duplicado(s) no lote")

    acum = float(m.get("divergencia_acumulada_pct", 0.0) or 0.0)
    if acum > th.limiar_acumulado_pct:
        worsen(PARTIAL, f"divergência acumulada {acum}% > {th.limiar_acumulado_pct}% "
                        f"(origem={m.get('qtd_total_origem')}, destino={m.get('qtd_total_destino')})")
    return status, msgs


class QualityChecker:
    """Calcula as métricas com Spark (somente agregações; nada de collect())."""

    def __init__(self, spark) -> None:
        self.spark = spark

    def compute(self, manifest: dict, target_table: str) -> dict:
        from pyspark.sql import functions as F

        run_id = manifest["_ingestion_id"]
        m = {
            "qtd_lida_origem": int(manifest.get("qtd_lida_origem", 0)),
            "qtd_total_origem": int(manifest.get("qtd_total_origem", 0)),
            "qtd_landing": 0, "qtd_nulos_source_id": 0, "qtd_duplicada_lote": 0,
            "qtd_gravada_destino": 0, "qtd_ausente_destino": 0, "qtd_total_destino": 0,
        }
        table_exists = self.spark.catalog.tableExists(target_table)
        bronze = self.spark.table(target_table) if table_exists else None

        if manifest.get("landing_path") and m["qtd_lida_origem"] > 0:
            lote = (self.spark.read.text(manifest["landing_path"])
                    .select(F.get_json_object("value", "$._id").alias("sid")))
            stats = lote.agg(
                F.count(F.lit(1)).alias("n"),
                F.sum(F.when(F.col("sid").isNull(), 1).otherwise(0)).alias("nulos"),
                F.countDistinct("sid").alias("distintos"),
            ).first()  # 1 linha agregada
            m["qtd_landing"] = int(stats["n"] or 0)
            m["qtd_nulos_source_id"] = int(stats["nulos"] or 0)
            m["qtd_duplicada_lote"] = m["qtd_landing"] - m["qtd_nulos_source_id"] - int(stats["distintos"] or 0)

            if bronze is not None:
                ids_bronze = bronze.select(F.col("_source_id").alias("sid")).distinct()
                m["qtd_ausente_destino"] = (lote.where("sid IS NOT NULL").distinct()
                                            .join(ids_bronze, "sid", "left_anti").count())
            else:
                m["qtd_ausente_destino"] = m["qtd_landing"] - m["qtd_nulos_source_id"]

        if bronze is not None:
            m["qtd_gravada_destino"] = bronze.where(F.col("_ingestion_id") == run_id).count()
            m["qtd_total_destino"] = bronze.select("_source_id").distinct().count()
        return derive_metrics(m)
