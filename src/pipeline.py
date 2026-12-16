"""Componente único de ingestão (R1): extract -> load -> control, igual para toda coleção."""
import datetime
import uuid
from typing import Optional

from .config import CollectionParams
from .control import RunLog
from .extractor import format_watermark
from .quality import Metrics, evaluate


class IngestionPipeline:
    """Recebe `CollectionParams` (database, collection, modo_carga, campo_watermark, destino)
    e orquestra os componentes injetados:

    - extractor: lê a origem            (src/extractor.py)
    - loader:    grava a landing        (src/loader.py: LandingWriter)
    - bronze:    landing -> Bronze      (src/loader.py: BronzeWriter), opcional
    - control:   watermark + log        (src/control.py)
    """

    def __init__(self, extractor, loader, control, bronze=None, cfg: Optional[dict] = None,
                 ingestion_id: Optional[str] = None):
        self.extractor = extractor
        self.loader = loader
        self.bronze = bronze
        self.control = control
        self.cfg = cfg or {}
        self.ingestion_id = ingestion_id or str(uuid.uuid4())   # run id da execução

    def run(self, params: CollectionParams) -> RunLog:
        start = datetime.datetime.now(datetime.timezone.utc)
        log = RunLog(self.ingestion_id, params.collection, params.modo_carga, start_time=start)
        try:
            wm_ini = None
            if params.modo_carga == "incremental":
                wm_ini = self.control.get_last_watermark(params.collection)
            log.watermark_inicial = wm_ini

            log.qtd_lida_origem = self.extractor.count_source(params, wm_ini)
            batches = self.extractor.read_batches(params, wm_ini)
            path, landed, max_wm = self.loader.write(batches, params, self.ingestion_id)

            m = Metrics(qtd_origem=log.qtd_lida_origem, qtd_landing=landed)
            if self.bronze and path:
                r = self.bronze.load(path, params, self.ingestion_id)
                m.inseridos, m.ignorados = r["inseridos"], r["ignorados"]
                m.quarentena, m.duplicados_lote = r["quarentena"], r["duplicados_lote"]
            elif not self.bronze:
                m.inseridos = landed          # sem Bronze: contabiliza só a landing

            log.qtd_gravada_destino = m.inseridos
            log.qtd_ignorada_duplicada = m.ignorados + m.duplicados_lote
            log.qtd_quarentena = m.quarentena

            q = evaluate(m, self.cfg)
            log.status, log.mensagem_erro = q.status, q.mensagem

            # watermark só avança em SUCCESS; senão mantém a anterior (nada é pulado)
            if q.status == "SUCCESS" and max_wm is not None:
                log.watermark_final = format_watermark(max_wm)
            else:
                log.watermark_final = wm_ini
        except Exception as e:  # noqa: BLE001 — registra a falha no log e segue para a próxima coleção
            log.status = "FAILED"
            log.mensagem_erro = f"{type(e).__name__}: {e}"[:1000]
            log.watermark_final = log.watermark_inicial
        finally:
            end = datetime.datetime.now(datetime.timezone.utc)
            log.end_time = end
            log.duracao_seg = (end - start).total_seconds()
            self.control.write_run_log(log)
        return log
