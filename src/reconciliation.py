from dataclasses import dataclass
from typing import Dict, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class ReconciliationResult:
    passed: bool
    status: str  # "SUCCESS" | "PARTIAL" | "FAILED"
    qtd_origem: int
    qtd_destino_lote: int
    qtd_destino_acumulada: Optional[int]
    divergencia_abs: int
    divergencia_pct: float
    null_key_pct: float
    duplicate_key_count: int
    reason: str

    def to_dict(self) -> Dict[str, object]:
        return {
            "passed": self.passed,
            "status": self.status,
            "qtd_origem": self.qtd_origem,
            "qtd_destino_lote": self.qtd_destino_lote,
            "qtd_destino_acumulada": self.qtd_destino_acumulada,
            "divergencia_abs": self.divergencia_abs,
            "divergencia_pct": self.divergencia_pct,
            "null_key_pct": self.null_key_pct,
            "duplicate_key_count": self.duplicate_key_count,
            "reason": self.reason,
        }


def reconcile_batch(
    source_df: DataFrame,
    target_df: DataFrame,
    ingestion_id: Optional[str] = None,
    key_col: str = "_source_id",
    max_divergence_pct: float = 0.0,
    max_null_key_pct: float = 0.0,
    allow_duplicates_in_batch: bool = False,
    fail_on_threshold: bool = False,
) -> ReconciliationResult:
    """Valida contagem origem x destino, nulos em chave e duplicidades no lote."""
    qtd_origem = source_df.count()
    qtd_destino_acumulada = target_df.count()

    batch_target_df = (
        target_df.filter(F.col("_ingestion_id") == ingestion_id)
        if ingestion_id and "_ingestion_id" in target_df.columns
        else target_df
    )
    qtd_destino_lote = batch_target_df.count()

    divergencia_abs = abs(qtd_origem - qtd_destino_lote)
    divergencia_pct = (
        round((divergencia_abs / qtd_origem) * 100.0, 4)
        if qtd_origem > 0
        else (0.0 if qtd_destino_lote == 0 else 100.0)
    )

    if qtd_origem > 0 and key_col in source_df.columns:
        null_keys = source_df.filter(F.col(key_col).isNull()).count()
        null_key_pct = round((null_keys / qtd_origem) * 100.0, 4)
    elif qtd_origem > 0:
        null_key_pct = 100.0
    else:
        null_key_pct = 0.0

    if qtd_destino_lote > 0 and key_col in batch_target_df.columns:
        dup_rows = (
            batch_target_df.filter(F.col(key_col).isNotNull())
            .groupBy(key_col)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )
        duplicate_key_count = int(dup_rows)
    else:
        duplicate_key_count = 0

    violations = []
    if divergencia_pct > max_divergence_pct:
        violations.append(
            f"divergencia_pct={divergencia_pct}% > limite={max_divergence_pct}% "
            f"(origem={qtd_origem}, destino_lote={qtd_destino_lote})"
        )
    if null_key_pct > max_null_key_pct:
        violations.append(
            f"null_key_pct={null_key_pct}% > limite={max_null_key_pct}% em {key_col}"
        )
    if not allow_duplicates_in_batch and duplicate_key_count > 0:
        violations.append(f"duplicate_key_count={duplicate_key_count} em {key_col}")

    if not violations:
        return ReconciliationResult(
            passed=True,
            status="SUCCESS",
            qtd_origem=qtd_origem,
            qtd_destino_lote=qtd_destino_lote,
            qtd_destino_acumulada=qtd_destino_acumulada,
            divergencia_abs=divergencia_abs,
            divergencia_pct=divergencia_pct,
            null_key_pct=null_key_pct,
            duplicate_key_count=duplicate_key_count,
            reason="OK",
        )

    reason_msg = "; ".join(violations)
    status = "FAILED" if fail_on_threshold else "PARTIAL"

    if fail_on_threshold:
        raise ValueError(f"Falha na reconciliacao: {reason_msg}")

    return ReconciliationResult(
        passed=False,
        status=status,
        qtd_origem=qtd_origem,
        qtd_destino_lote=qtd_destino_lote,
        qtd_destino_acumulada=qtd_destino_acumulada,
        divergencia_abs=divergencia_abs,
        divergencia_pct=divergencia_pct,
        null_key_pct=null_key_pct,
        duplicate_key_count=duplicate_key_count,
        reason=reason_msg,
    )