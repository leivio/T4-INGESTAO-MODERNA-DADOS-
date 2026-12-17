"""Orquestração: extract (Mongo -> landing) e bronze (landing -> Delta + controle).

As duas etapas são desacopladas por manifestos na landing, então podem rodar
no mesmo notebook (run) ou como tasks separadas de um Workflow
(jobs/ingestion_job.py -> jobs/bronze_job.py).
"""
from __future__ import annotations

import os
import uuid

from .bronze import BronzeLoader
from .config import CollectionConfig, PipelineConfig
from .control import ControlLog, RunRecord
from .extractor import MongoExtractor
from .landing import LandingWriter, list_pending_manifests, mark_manifest_processed, write_manifest
from .quality import FAILED, QualityChecker, QualityThresholds, decide_status
from .utils import log, new_run_id, to_json_line, truncate, utc_now
from .watermark import Watermark, from_log, max_value, serialize_id, serialize_value


def _has_landing_files(path: str) -> bool:
    if not os.path.isdir(path):
        return False
    for _root, _dirs, files in os.walk(path):
        if any(f.endswith(".jsonl") for f in files):
            return True
    return False


class IngestionPipeline:
    def __init__(self, spark, config: PipelineConfig) -> None:
        self.spark = spark
        self.cfg = config
        self.control = ControlLog(spark, config.control_table)
        self.thresholds = QualityThresholds.from_config(config.qualidade)

    def setup(self) -> None:
        tz = self.cfg.destino.get("timezone", "UTC")
        try:
            self.spark.conf.set("spark.sql.session.timeZone", tz)
        except Exception:  # noqa: BLE001
            pass
        self.control.ensure_table()

    # =============================================================== EXTRACT
    def run_extract(self, collections: list[CollectionConfig], mongo_uri: str,
                    run_id: str | None = None) -> list[dict]:
        """Extrai cada coleção para a landing e grava 1 manifesto por coleção.
        Um único run_id (= _ingestion_id) por execução da pipeline."""
        self.setup()
        run_id = str(uuid.UUID(run_id)) if run_id else new_run_id()  # precisa ser UUID (R4)
        results = []
        with MongoExtractor(mongo_uri, self.cfg.origem.get("conexao"),
                            self.cfg.origem.get("retry")) as extractor:
            extractor.ping()
            for cc in collections:
                results.append(self._extract_one(extractor, cc, run_id))
        return results

    def _extract_one(self, extractor: MongoExtractor, cc: CollectionConfig, run_id: str) -> dict:
        start = utc_now()
        record = RunRecord(run_id, self.cfg.pipeline_name, cc.database, cc.collection,
                           load_type=cc.modo_carga, campo_watermark=cc.campo_watermark,
                           destino=cc.destino, start_time=start, _ingestion_date=start.date())
        writer = None
        try:
            # ---- watermark persistida (somente para incremental)
            start_wm = None
            if cc.is_incremental:
                last = self.control.last_watermark(cc.database, cc.collection)
                if last is not None:
                    start_wm = from_log(last[0], last[1], cc.tipo_watermark)
            # 1ª execução de uma coleção incremental é, na prática, carga inicial full
            has_wm = start_wm is not None and not start_wm.is_empty
            load_type = "incremental" if (cc.is_incremental and has_wm) else "full"
            record.load_type = load_type
            if has_wm:
                record.watermark_inicial = serialize_value(start_wm.value, cc.tipo_watermark)
                record.watermark_inicial_id = serialize_id(start_wm.last_id)

            total_origem = extractor.count(cc.database, cc.collection)
            ingestion_date = start.strftime("%Y-%m-%d")
            final_dir = self.cfg.landing_run_path(cc, ingestion_date, run_id, load_type)
            writer = LandingWriter(self.cfg.staging_path(cc, run_id), final_dir,
                                   self.cfg.extracao.get("max_registros_por_arquivo", 25000))

            last_key: Watermark | None = None
            max_wm = None
            for doc in extractor.iter_documents(cc, start_wm):
                writer.write(to_json_line(doc))
                if cc.is_incremental:  # leitura ordenada: último doc = maior chave
                    last_key = Watermark(doc.get(cc.campo_watermark), doc.get("_id"))
                elif cc.campo_watermark:
                    max_wm = max_value(max_wm, doc.get(cc.campo_watermark))
            files = writer.publish()

            if cc.is_incremental:
                end_wm = last_key or start_wm or Watermark()
            else:
                end_wm = Watermark(max_wm, None)

            manifest = {
                "_ingestion_id": run_id,
                "pipeline": self.cfg.pipeline_name,
                "database": cc.database,
                "collection": cc.collection,
                "load_type": load_type,
                "campo_watermark": cc.campo_watermark,
                "watermark_inicial": record.watermark_inicial,
                "watermark_inicial_id": record.watermark_inicial_id,
                "watermark_final": serialize_value(end_wm.value, cc.tipo_watermark),
                "watermark_final_id": serialize_id(end_wm.last_id),
                "qtd_lida_origem": writer.records,
                "qtd_total_origem": total_origem,
                "qtd_arquivos_landing": len(files),
                "landing_path": final_dir if files else None,
                "destino": cc.destino,
                "start_time": start.isoformat(),
                "extract_end_time": utc_now().isoformat(),
            }
            write_manifest(self.cfg.manifest_dir(cc), manifest)
            log.info("[extract] %s: %d docs (%s) -> %d arquivo(s)", cc.collection,
                     writer.records, load_type, len(files))
            return {"collection": cc.collection, "status": "EXTRACTED", **manifest}
        except Exception as exc:  # noqa: BLE001 - registra e segue para a próxima coleção
            if writer is not None:
                writer.abort()
            record.qtd_lida_origem = writer.records if writer else 0
            record.finish(FAILED, utc_now(), truncate(f"[extract] {type(exc).__name__}: {exc}"))
            self.control.append(record)
            log.error("[extract] %s falhou: %s", cc.collection, exc)
            return {"collection": cc.collection, "status": FAILED, "mensagem_erro": record.mensagem_erro}

    # ================================================================ BRONZE
    def run_bronze(self, collections: list[CollectionConfig]) -> list[RunRecord]:
        """Consolida a landing na Bronze e registra 1 linha de controle por manifesto pendente."""
        self.setup()
        loader = BronzeLoader(self.spark, self.cfg)
        checker = QualityChecker(self.spark)
        records: list[RunRecord] = []
        for cc in collections:
            pending = [m for m in list_pending_manifests(self.cfg.manifest_dir(cc))
                       if not self.control.is_logged(m["_ingestion_id"], cc.collection)]
            error = None
            try:
                has_new_files = any(m.get("qtd_arquivos_landing") for m in pending)
                if has_new_files and _has_landing_files(self.cfg.landing_collection_path(cc)):
                    loader.load(cc)
                else:
                    # sem arquivo novo (ex.: incremental sem novidades, coleção vazia):
                    # não abre stream - economiza recurso e evita custo de inicialização
                    log.info("[bronze] %s: nenhum arquivo novo na landing; stream não iniciado",
                             cc.collection)
            except Exception as exc:  # noqa: BLE001
                error = truncate(f"[bronze] {type(exc).__name__}: {exc}")
                log.error("[bronze] %s falhou: %s", cc.collection, exc)

            for manifest in pending:
                records.append(self._log_manifest(cc, manifest, checker, error))
                mark_manifest_processed(manifest)
        return records

    def _log_manifest(self, cc: CollectionConfig, m: dict, checker: QualityChecker,
                      error: str | None) -> RunRecord:
        import datetime as dt

        start = dt.datetime.fromisoformat(m["start_time"])
        record = RunRecord(
            m["_ingestion_id"], m["pipeline"], m["database"], m["collection"],
            load_type=m["load_type"], campo_watermark=m.get("campo_watermark"),
            watermark_inicial=m.get("watermark_inicial"),
            watermark_inicial_id=m.get("watermark_inicial_id"),
            watermark_final=m.get("watermark_final"),
            watermark_final_id=m.get("watermark_final_id"),
            qtd_lida_origem=m.get("qtd_lida_origem"), qtd_total_origem=m.get("qtd_total_origem"),
            qtd_arquivos_landing=m.get("qtd_arquivos_landing"), landing_path=m.get("landing_path"),
            destino=m.get("destino", cc.destino), start_time=start, _ingestion_date=start.date(),
        )
        if error:
            return self._append(record.finish(FAILED, utc_now(), error))
        try:
            metrics = checker.compute(m, cc.destino)
            record.apply_metrics(metrics)
            status, msgs = decide_status(metrics, self.thresholds)
            if m.get("qtd_lida_origem", 0) == 0:
                msgs.insert(0, "sem registros novos na origem")
            return self._append(record.finish(status, utc_now(), "; ".join(msgs) or None))
        except Exception as exc:  # noqa: BLE001
            return self._append(record.finish(FAILED, utc_now(),
                                              truncate(f"[quality] {type(exc).__name__}: {exc}")))

    def _append(self, record: RunRecord) -> RunRecord:
        self.control.append(record)
        log.info("[control] %s %s: %s lidos / %s gravados -> %s", record.collection,
                 record.load_type, record.qtd_lida_origem, record.qtd_gravada_destino, record.status)
        return record

    # ================================================================== ALL
    def run(self, collections: list[CollectionConfig], mongo_uri: str) -> list[RunRecord]:
        self.run_extract(collections, mongo_uri)
        return self.run_bronze(collections)
