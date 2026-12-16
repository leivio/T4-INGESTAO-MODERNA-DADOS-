"""Gera os PNGs de evidência a partir do control_ingestion_log (Delta local).

Renderiza, em estilo terminal, o resultado da query abaixo para cada uma das 3 primeiras execuções
(ordenadas por start_time). Os dados vêm da tabela, não são digitados.

    SELECT _ingestion_id, collection, load_type, watermark_inicial, watermark_final,
           qtd_lida_origem, qtd_gravada_destino, qtd_ignorada_duplicada, status, mensagem_erro
    FROM bronze.control_ingestion_log WHERE _ingestion_id = '<run>' ORDER BY start_time

Uso: python jobs/gerar_evidencias_png.py [--workdir .local_lake] [--out docs/evidencias]
"""
import argparse
import os
import sys

from PIL import Image, ImageDraw, ImageFont

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from src.config import load_pipeline_config  # noqa: E402
from src.local_backend import LocalControl  # noqa: E402

NOMES = [
    "execucao_01_full_load.png",
    "execucao_02_incremental_sem_novidades.png",
    "execucao_03_incremental_com_dados.png",
]
TITULOS = ["Execução 1 — carga full inicial", "Execução 2 — incremental sem novidades",
           "Execução 3 — incremental com dados novos"]
COLS = ["collection", "load_type", "watermark_inicial", "watermark_final", "qtd_lida_origem",
        "qtd_gravada_destino", "qtd_ignorada_duplicada", "status"]
HEAD = ["collection", "load_type", "watermark_inicial", "watermark_final", "lida_origem",
        "gravada_dest", "ignorada_dup", "status"]


def fmt(v):
    return "NULL" if v is None else str(v)


def render(titulo, run_id, rows, path):
    font = ImageFont.truetype("C:/Windows/Fonts/consola.ttf", 16)
    lw, lh = font.getbbox("M")[2], 24
    cells = [[fmt(r[c]) for c in COLS] for r in rows]
    widths = [max(len(h), *(len(r[i]) for r in cells)) for i, h in enumerate(HEAD)]
    sep = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    line = lambda vals: "| " + " | ".join(v.ljust(w) for v, w in zip(vals, widths)) + " |"  # noqa: E731
    out = [f"$ python jobs/run_local.py --log   # {titulo}",
           f"> SELECT ... FROM bronze.control_ingestion_log WHERE _ingestion_id = '{run_id}'", "",
           sep, line(HEAD), sep] + [line(c) for c in cells] + [sep,
           f"{len(rows)} linhas | _ingestion_id = {run_id}"]
    w = max(len(s) for s in out) * lw + 40
    img = Image.new("RGB", (w, lh * len(out) + 40), "#1e1e1e")
    d = ImageDraw.Draw(img)
    for i, s in enumerate(out):
        color = "#9cdcfe" if s.startswith(("$", ">")) else "#d4d4d4"
        if "SUCCESS" in s and s.startswith("|") and "status" not in s:
            color = "#b5e8a0"
        d.text((20, 20 + i * lh), s, font=font, fill=color)
    img.save(path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default=os.path.join(ROOT, ".local_lake"))
    ap.add_argument("--out", default=os.path.join(ROOT, "docs", "evidencias"))
    a = ap.parse_args()
    cfg = load_pipeline_config(os.path.join(ROOT, "config", "pipeline_config.yaml"))
    t = LocalControl(os.path.join(a.workdir, "lake"), cfg).read_all().sort_by("start_time")
    rows = t.to_pylist()
    runs = []
    for r in rows:                                   # execuções em ordem cronológica
        if r["_ingestion_id"] not in runs:
            runs.append(r["_ingestion_id"])
    for i, run in enumerate(runs[:3]):
        sel = [r for r in rows if r["_ingestion_id"] == run]
        render(TITULOS[i], run, sel, os.path.join(a.out, NOMES[i]))
        print("gerado", NOMES[i], len(sel), "linhas")


if __name__ == "__main__":
    main()
