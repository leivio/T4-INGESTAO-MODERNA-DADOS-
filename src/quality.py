"""QUALITY (R8): reconciliação e validações ao final de cada execução.

Funções puras (sem Spark) -> testáveis localmente. Limiares em pipeline_config.yaml (`quality`).

Regras:
- divergência origem x landing  > fail_divergence_pct -> FAILED ; > max_divergence_pct -> PARTIAL
- contabilidade do lote: landing == inseridos + ignorados(já existiam) + quarentena + duplicados_no_lote;
  qualquer diferença é divergência (nenhum registro some silenciosamente)
- % de _source_id nulo/inválido (vai para quarentena) > max_null_key_pct -> PARTIAL
- % de _source_id duplicado dentro do lote > max_duplicate_key_pct -> PARTIAL
"""
from dataclasses import dataclass, field


@dataclass
class Metrics:
    qtd_origem: int
    qtd_landing: int
    inseridos: int = 0
    ignorados: int = 0            # já existiam na Bronze (idempotência)
    quarentena: int = 0           # _source_id nulo / JSON inválido
    duplicados_lote: int = 0      # mesma chave+hash repetida no mesmo lote


@dataclass
class QualityResult:
    status: str
    divergencia_pct: float
    null_key_pct: float
    duplicate_key_pct: float
    problemas: list = field(default_factory=list)

    @property
    def mensagem(self):
        return "; ".join(self.problemas) if self.problemas else None


def _pct(part: float, total: float) -> float:
    return 0.0 if not total else round(100.0 * part / total, 4)


def evaluate(m: Metrics, cfg: dict) -> QualityResult:
    q = cfg.get("quality", {})
    max_div = q.get("max_divergence_pct", 0.0)
    fail_div = q.get("fail_divergence_pct", 1.0)
    max_null = q.get("max_null_key_pct", 0.0)
    max_dup = q.get("max_duplicate_key_pct", 0.0)

    problemas = []
    status = "SUCCESS"

    # origem x landing (contagem na origem x contagem gravada)
    div = _pct(abs(m.qtd_origem - m.qtd_landing), m.qtd_origem)
    # landing x bronze (contabilidade do lote)
    contabilizado = m.inseridos + m.ignorados + m.quarentena + m.duplicados_lote
    div_bronze = _pct(abs(m.qtd_landing - contabilizado), m.qtd_landing)
    worst = max(div, div_bronze)
    if worst > fail_div:
        status = "FAILED"
        problemas.append(f"divergência {worst}% > {fail_div}% (origem={m.qtd_origem}, landing={m.qtd_landing}, bronze={contabilizado})")
    elif worst > max_div:
        status = "PARTIAL"
        problemas.append(f"divergência {worst}% > {max_div}% (origem={m.qtd_origem}, landing={m.qtd_landing}, bronze={contabilizado})")

    null_pct = _pct(m.quarentena, m.qtd_landing)
    if null_pct > max_null:
        status = "FAILED" if status == "FAILED" else "PARTIAL"
        problemas.append(f"{m.quarentena} registro(s) com _source_id nulo/inválido em quarentena ({null_pct}%)")

    dup_pct = _pct(m.duplicados_lote, m.qtd_landing)
    if dup_pct > max_dup:
        status = "FAILED" if status == "FAILED" else "PARTIAL"
        problemas.append(f"{m.duplicados_lote} duplicado(s) no lote ({dup_pct}%)")

    return QualityResult(status, worst, null_pct, dup_pct, problemas)
