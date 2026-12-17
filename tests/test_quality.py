from mflix_ingestion.quality import (
    FAILED,
    PARTIAL,
    SUCCESS,
    QualityThresholds,
    decide_status,
    derive_metrics,
    pct,
)

TH = QualityThresholds(limiar_partial_pct=0.0, limiar_failed_pct=1.0, limiar_acumulado_pct=0.5)


def base(**kw):
    m = dict(qtd_lida_origem=1000, qtd_landing=1000, qtd_gravada_destino=1000,
             qtd_ausente_destino=0, qtd_nulos_source_id=0, qtd_duplicada_lote=0,
             qtd_total_origem=1000, qtd_total_destino=1000)
    m.update(kw)
    return derive_metrics(m)


def test_pct():
    assert pct(1, 0) == 0.0
    assert pct(1, 4) == 25.0


def test_sucesso():
    assert decide_status(base(), TH) == (SUCCESS, [])


def test_reexecucao_idempotente_e_sucesso():
    m = base(qtd_gravada_destino=0)  # tudo já existia
    assert m["qtd_ignorada_idempotencia"] == 1000
    assert decide_status(m, TH)[0] == SUCCESS


def test_lote_vazio_e_sucesso():
    m = base(qtd_lida_origem=0, qtd_landing=0, qtd_gravada_destino=0)
    assert decide_status(m, TH)[0] == SUCCESS


def test_divergencia_pequena_partial():
    m = base(qtd_ausente_destino=5)  # 0.5%
    assert decide_status(m, TH)[0] == PARTIAL


def test_divergencia_grande_failed():
    m = base(qtd_ausente_destino=50)  # 5%
    assert decide_status(m, TH)[0] == FAILED


def test_nulos_failed():
    status, msgs = decide_status(base(qtd_nulos_source_id=1), TH)
    assert status == FAILED and "nulo" in msgs[0]


def test_duplicidade_partial():
    assert decide_status(base(qtd_duplicada_lote=2), TH)[0] == PARTIAL


def test_divergencia_acumulada_partial():
    m = base(qtd_total_destino=900)  # 10% abaixo da origem
    assert decide_status(m, TH)[0] == PARTIAL


def test_pior_status_prevalece():
    m = base(qtd_duplicada_lote=2, qtd_nulos_source_id=1)
    assert decide_status(m, TH)[0] == FAILED
