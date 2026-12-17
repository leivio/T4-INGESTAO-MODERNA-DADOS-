"""Landing zone: escrita de JSONL em lotes + publicação atômica + manifestos.

Protocolo de escrita (evita que o Auto Loader leia arquivo pela metade):
  1. grava part-NNNNN.jsonl em  <landing>/_staging/<run_id>/...  (fora do path monitorado)
  2. rotaciona o arquivo a cada `max_registros_por_arquivo` linhas (evita small files)
  3. publish(): move os arquivos completos para o diretório final da execução
  4. grava o manifesto da execução em <landing>/_manifests/...  (lido pelo bronze_job)
Em falha: abort() remove o staging; nada fica visível para a Bronze.

Usa apenas I/O de arquivo (FUSE dos Volumes do Unity Catalog), sem dbutils.
"""
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import IO


class LandingWriter:
    def __init__(self, staging_dir: str, final_dir: str, max_records_per_file: int = 25000,
                 file_prefix: str = "part") -> None:
        self.staging_dir = staging_dir
        self.final_dir = final_dir
        self.max_records_per_file = max(1, int(max_records_per_file))
        self.file_prefix = file_prefix
        self.records = 0
        self._file_records = 0
        self._file_index = 0
        self._fh: IO[str] | None = None
        self._staged: list[str] = []
        self.published: list[str] = []

    def __enter__(self) -> "LandingWriter":
        return self

    def __exit__(self, exc_type, *_) -> None:
        if exc_type is not None:
            self.abort()

    def _open_next(self) -> None:
        os.makedirs(self.staging_dir, exist_ok=True)
        path = os.path.join(self.staging_dir, f"{self.file_prefix}-{self._file_index:05d}.jsonl")
        self._fh = open(path, "w", encoding="utf-8", newline="\n")
        self._staged.append(path)
        self._file_index += 1
        self._file_records = 0

    def _close_current(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def write(self, json_line: str) -> None:
        if self._fh is None or self._file_records >= self.max_records_per_file:
            self._close_current()
            self._open_next()
        self._fh.write(json_line)
        self._fh.write("\n")
        self._file_records += 1
        self.records += 1

    def publish(self) -> list[str]:
        """Move os arquivos do staging para o destino final. 0 registros => 0 arquivos."""
        self._close_current()
        if self._staged:
            os.makedirs(self.final_dir, exist_ok=True)
            for src in self._staged:
                dst = os.path.join(self.final_dir, os.path.basename(src))
                shutil.move(src, dst)
                self.published.append(dst)
        self._cleanup_staging()
        return list(self.published)

    def abort(self) -> None:
        self._close_current()
        self._cleanup_staging()

    def _cleanup_staging(self) -> None:
        # remove <landing>/_staging/<run_id>/... inteiro desta coleção
        shutil.rmtree(self.staging_dir, ignore_errors=True)


# ---------------------------------------------------------------- manifestos
def write_manifest(manifest_dir: str, manifest: dict) -> str:
    os.makedirs(manifest_dir, exist_ok=True)
    final = os.path.join(manifest_dir, f"{manifest['_ingestion_id']}.json")
    tmp = final + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2, default=str)
    os.replace(tmp, final)
    return final


def list_pending_manifests(manifest_dir: str) -> list[dict]:
    """Manifestos ainda não consolidados na Bronze, em ordem de início."""
    if not os.path.isdir(manifest_dir):
        return []
    manifests = []
    for name in os.listdir(manifest_dir):
        if name.endswith(".json"):
            path = os.path.join(manifest_dir, name)
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
            data["_manifest_path"] = path
            manifests.append(data)
    return sorted(manifests, key=lambda m: m.get("start_time", ""))


def mark_manifest_processed(manifest: dict) -> None:
    path = Path(manifest["_manifest_path"])
    processed = path.parent / "processed"
    processed.mkdir(parents=True, exist_ok=True)
    shutil.move(str(path), str(processed / path.name))
