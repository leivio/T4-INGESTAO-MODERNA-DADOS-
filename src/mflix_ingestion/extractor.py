"""EXTRACT — lê a origem em streaming e grava arquivos JSON Lines na landing (volume do Unity Catalog).

Boas práticas (R2) aplicadas aqui:
- leitura paginada: o cursor busca `batch_size` documentos por vez do servidor;
- projection/pushdown: campos sensíveis/largos são excluídos NA ORIGEM (collections.json);
- sem collect()/list(cursor): cada documento é escrito no arquivo assim que chega, então a memória
  usada não depende do tamanho da coleção;
- controle de arquivos: no máximo `docs_por_arquivo` documentos por arquivo (evita small files e
  arquivo gigante);
- retry com backoff exponencial em falha de rede; uma tentativa que falha apaga o que gravou,
  então o retry não duplica arquivos.
"""

from __future__ import annotations

import datetime as dt
import os
import shutil
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional

from .config import CollectionConfig, PipelineConfig
from .sources import Source, SourceNotAvailable
from .utils import (build_incremental_filter, doc_to_json, landing_file_name, max_watermark, utc_now,
                    watermark_to_str, with_retry)

STATUS_EXTRACTED = "EXTRACTED"
STATUS_FAILED = "FAILED"


@dataclass
class ExtractionResult:
    ingestion_id: str
    collection: str
    load_type: str
    source_mode: str
    watermark_campo: Optional[str]
    watermark_inicial: Optional[str]
    watermark_final: Optional[str]
    qtd_lida_origem: int
    qtd_total_origem: Optional[int]
    arquivos: List[str] = field(default_factory=list)
    start_time: dt.datetime = field(default_factory=utc_now)
    end_time: Optional[dt.datetime] = None
    status: str = STATUS_EXTRACTED
    mensagem_erro: Optional[str] = None
    job_run_id: Optional[str] = None


def _finalizar_arquivo(tmp: str, final: str) -> None:
    try:
        os.replace(tmp, final)
    except OSError:  # alguns sistemas de arquivo FUSE não suportam rename atômico
        shutil.move(tmp, final)


class Extractor:
    def __init__(self, source: Source, cfg: PipelineConfig, log: Callable[[str], None] = print,
                 landing_root: Optional[str] = None):
        self.source = source
        self.cfg = cfg
        self.log = log
        self.landing_root = landing_root or cfg.landing_root  # override usado nos testes locais

    def landing_dir(self, col: CollectionConfig) -> str:
        return f"{self.landing_root}/{col.collection}"

    def failed_result(self, col: CollectionConfig, ingestion_id: str, mensagem: str,
                      job_run_id: Optional[str] = None) -> ExtractionResult:
        """Resultado FAILED sem tentar ler (ex.: origem inteira inacessível)."""
        agora = utc_now()
        return ExtractionResult(
            ingestion_id=ingestion_id, collection=col.collection, load_type=col.modo_carga,
            source_mode=self.cfg.modo_origem, watermark_campo=col.campo_watermark,
            watermark_inicial=None, watermark_final=None, qtd_lida_origem=0, qtd_total_origem=None,
            start_time=agora, end_time=agora, status=STATUS_FAILED, mensagem_erro=mensagem[:2000],
            job_run_id=job_run_id)

    def extract(self, col: CollectionConfig, ingestion_id: str, watermark_inicial: Optional[str],
                job_run_id: Optional[str] = None) -> ExtractionResult:
        inicio = utc_now()
        # Coleção incremental sem watermark ainda = primeira execução = carga full inicial.
        load_type = "incremental" if (col.incremental and watermark_inicial) else "full"
        filtro = build_incremental_filter(col.campo_watermark, watermark_inicial, col.tipo_watermark) \
            if load_type == "incremental" else {}

        resultado = ExtractionResult(
            ingestion_id=ingestion_id, collection=col.collection, load_type=load_type,
            source_mode=self.cfg.modo_origem, watermark_campo=col.campo_watermark,
            watermark_inicial=watermark_inicial, watermark_final=watermark_inicial,
            qtd_lida_origem=0, qtd_total_origem=None, start_time=inicio, job_run_id=job_run_id,
        )

        def tentativa() -> None:
            resultado.qtd_total_origem = self.source.count(col.collection)
            lidos, arquivos, maior_wm = self._gravar(col, ingestion_id, load_type, filtro, inicio)
            resultado.qtd_lida_origem = lidos
            resultado.arquivos = arquivos
            if col.campo_watermark and maior_wm is not None:
                resultado.watermark_final = watermark_to_str(maior_wm, col.tipo_watermark)

        def ao_repetir(n: int, exc: BaseException) -> None:
            self.log(f"[{col.collection}] falha de rede ({type(exc).__name__}); tentativa {n} de "
                     f"{self.cfg.max_retries} em {self.cfg.backoff_base_seg ** n:.0f}s")

        try:
            with_retry(tentativa, self.source.retryable_exceptions, self.cfg.max_retries,
                       self.cfg.backoff_base_seg, on_retry=ao_repetir)
        except SourceNotAvailable as exc:
            resultado.status, resultado.mensagem_erro = STATUS_FAILED, str(exc)
        except Exception as exc:  # noqa: BLE001 - a falha vai para a tabela de controle
            resultado.status, resultado.mensagem_erro = STATUS_FAILED, f"{type(exc).__name__}: {exc}"[:2000]
        resultado.end_time = utc_now()
        self.log(f"[{col.collection}] {resultado.status} load_type={load_type} lidos={resultado.qtd_lida_origem} "
                 f"arquivos={len(resultado.arquivos)} watermark={resultado.watermark_inicial} -> {resultado.watermark_final}")
        return resultado

    def _gravar(self, col: CollectionConfig, ingestion_id: str, load_type: str, filtro: dict,
                ts: dt.datetime):
        """Uma tentativa completa. Se falhar no meio, apaga tudo que esta tentativa gravou."""
        destino = self.landing_dir(col)
        os.makedirs(destino, exist_ok=True)
        gravados: List[str] = []
        tmp_atual: Optional[str] = None
        handle = None
        lidos, no_arquivo, parte = 0, 0, 0
        maior_wm: Any = None
        try:
            for doc in self.source.find(col.collection, filtro, col.projection, self.cfg.batch_size):
                if handle is None:
                    parte += 1
                    nome = landing_file_name(col.collection, ts, ingestion_id, load_type, parte)
                    tmp_atual = f"{destino}/{nome}.tmp"
                    handle = open(tmp_atual, "w", encoding="utf-8")
                handle.write(doc_to_json(doc) + "\n")
                lidos += 1
                no_arquivo += 1
                if col.campo_watermark:
                    maior_wm = max_watermark(maior_wm, doc.get(col.campo_watermark))
                if no_arquivo >= self.cfg.docs_por_arquivo:
                    handle.close()
                    handle = None
                    _finalizar_arquivo(tmp_atual, tmp_atual[:-4])
                    gravados.append(tmp_atual[:-4])
                    tmp_atual, no_arquivo = None, 0
            if handle is not None:
                handle.close()
                handle = None
                _finalizar_arquivo(tmp_atual, tmp_atual[:-4])
                gravados.append(tmp_atual[:-4])
                tmp_atual = None
        except BaseException:
            if handle is not None:
                handle.close()
            for caminho in gravados + ([tmp_atual] if tmp_atual else []):
                if caminho and os.path.exists(caminho):
                    os.remove(caminho)
            raise
        return lidos, gravados, maior_wm
