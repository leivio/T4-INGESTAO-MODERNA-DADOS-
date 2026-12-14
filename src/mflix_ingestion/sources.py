"""EXTRACT — acesso à origem.

MongoSource : lê o MongoDB de verdade com pymongo (mesma abordagem do MongoReader da aula).
FileSource  : lê o dump oficial das coleções (Extended JSON exportado do MongoDB) guardado num volume.
              Existe porque contas trial do Databricks não têm saída para a internet e não alcançam
              o MongoDB. Devolve os MESMOS tipos BSON (ObjectId, datetime) que o pymongo, então o
              resto do pipeline é idêntico nos dois modos.
"""

from __future__ import annotations

import abc
import datetime as dt
import glob
import os
from typing import Any, Iterator, List, Optional, Tuple, Type


class SourceNotAvailable(RuntimeError):
    """A origem não existe ou não está acessível (ex.: arquivo de dump ausente)."""


class Source(abc.ABC):
    label: str = "origem"

    @property
    @abc.abstractmethod
    def retryable_exceptions(self) -> Tuple[Type[BaseException], ...]:
        ...

    @abc.abstractmethod
    def count(self, collection: str, filtro: Optional[dict] = None) -> int:
        ...

    @abc.abstractmethod
    def find(self, collection: str, filtro: Optional[dict], projection: Optional[dict], batch_size: int) -> Iterator[dict]:
        """Itera os documentos em streaming (nunca carrega a coleção inteira em memória)."""

    @abc.abstractmethod
    def insert(self, collection: str, docs: List[dict]) -> int:
        ...

    def close(self) -> None:
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class MongoSource(Source):
    label = "mongodb"

    def __init__(self, uri: str, database: str, server_selection_timeout_ms: int = 15_000, client: Any = None):
        if client is None:
            from pymongo import MongoClient

            # Um único MongoClient por execução: ele mantém um pool de conexões
            # reaproveitado por todas as coleções (R2: reuso de conexão).
            client = MongoClient(
                uri,
                serverSelectionTimeoutMS=server_selection_timeout_ms,
                socketTimeoutMS=300_000,
                maxPoolSize=10,
                retryReads=True,
                appName="trabalho-final-ingestao-mflix",
            )
        self.client = client
        self.db = client[database]

    @property
    def retryable_exceptions(self):
        from pymongo.errors import AutoReconnect, ConnectionFailure, NetworkTimeout, ServerSelectionTimeoutError

        return (AutoReconnect, ConnectionFailure, NetworkTimeout, ServerSelectionTimeoutError)

    def ping(self) -> None:
        self.client.admin.command("ping")

    def count(self, collection, filtro=None):
        return self.db[collection].count_documents(filtro or {})

    def find(self, collection, filtro, projection, batch_size):
        # batch_size: o cursor busca os documentos do servidor em lotes (R2: leitura paginada)
        cursor = self.db[collection].find(filter=filtro or {}, projection=projection, batch_size=batch_size)
        try:
            for doc in cursor:
                yield doc
        finally:
            cursor.close()

    def insert(self, collection, docs):
        return len(self.db[collection].insert_many(docs).inserted_ids)

    def close(self):
        self.client.close()


class FileSource(Source):
    """Simula o MongoDB a partir de arquivos <dump_path>/<collection>*.json (um documento por linha
    ou um array JSON), no formato Extended JSON do mongoexport."""

    label = "arquivo"

    def __init__(self, dump_path: str):
        self.dump_path = dump_path.rstrip("/")

    @property
    def retryable_exceptions(self):
        return (OSError,)

    def _files(self, collection: str) -> List[str]:
        """Aceita <collection>.json, <collection>_*.json (inserts simulados) e <db>.<collection>.json
        (nome do arquivo baixado do Hugging Face, ex.: sample_mflix.embedded_movies.json)."""
        def pertence(nome: str) -> bool:
            return (nome == f"{collection}.json" or nome.startswith(f"{collection}_")
                    or nome.endswith(f".{collection}.json"))

        arquivos = sorted(f for f in glob.glob(os.path.join(self.dump_path, "*.json"))
                          if pertence(os.path.basename(f)))
        if not arquivos:
            raise SourceNotAvailable(f"nenhum arquivo de dump para '{collection}' em {self.dump_path}")
        return arquivos

    @staticmethod
    def _id_simulado(arquivo: str, posicao: int):
        """ObjectId determinístico para documento sem _id no dump.

        No MongoDB todo documento tem _id: quando um arquivo sem _id é importado (mongoimport/insert),
        o próprio banco cria um ObjectId. O export do embedded_movies publicado no Hugging Face veio
        sem _id, então o FileSource faz o papel do banco. O id é derivado de (arquivo, posição), então
        é o MESMO a cada leitura — senão a carga deixaria de ser idempotente.
        """
        import hashlib

        from bson import ObjectId

        return ObjectId(hashlib.md5(f"{os.path.basename(arquivo)}:{posicao}".encode()).digest()[:12])

    @classmethod
    def _read_file(cls, path: str) -> Iterator[dict]:
        from bson import json_util

        def com_id(doc: dict, posicao: int) -> dict:
            if "_id" in doc:
                return doc
            return {"_id": cls._id_simulado(path, posicao), **doc}

        with open(path, encoding="utf-8") as f:
            inicio = f.read(1)
            while inicio and inicio.isspace():
                inicio = f.read(1)
            f.seek(0)
            if inicio == "[":
                for i, doc in enumerate(json_util.loads(f.read())):
                    yield com_id(doc, i)
            else:
                i = 0
                for line in f:
                    if line.strip():
                        yield com_id(json_util.loads(line), i)
                        i += 1

    @staticmethod
    def _match(doc: dict, filtro: Optional[dict]) -> bool:
        """Implementa o subconjunto de operadores que o pipeline usa: igualdade, $gt e $gte."""
        for campo, cond in (filtro or {}).items():
            if campo not in doc:
                return False  # mesma semântica do MongoDB: campo ausente não satisfaz $gt
            valor = doc[campo]
            if isinstance(cond, dict):
                for op, ref in cond.items():
                    if op not in ("$gt", "$gte"):
                        raise NotImplementedError(f"operador {op} não suportado no FileSource")
                    try:
                        if op == "$gt" and not valor > ref:
                            return False
                        if op == "$gte" and not valor >= ref:
                            return False
                    except TypeError:
                        return False
            elif valor != cond:
                return False
        return True

    @staticmethod
    def _project(doc: dict, projection: Optional[dict]) -> dict:
        if not projection:
            return doc
        excluir = {k for k, v in projection.items() if v == 0}
        return {k: v for k, v in doc.items() if k not in excluir}

    def count(self, collection, filtro=None):
        return sum(1 for f in self._files(collection) for d in self._read_file(f) if self._match(d, filtro))

    def find(self, collection, filtro, projection, batch_size):
        for arquivo in self._files(collection):
            for doc in self._read_file(arquivo):
                if self._match(doc, filtro):
                    yield self._project(doc, projection)

    def insert(self, collection, docs):
        """Grava documentos novos num arquivo extra, como se fosse um insert na origem (Execução 3)."""
        from bson import json_util

        os.makedirs(self.dump_path, exist_ok=True)
        ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%f")
        path = os.path.join(self.dump_path, f"{collection}_inseridos_{ts}.json")
        with open(path, "w", encoding="utf-8") as f:
            for doc in docs:
                f.write(json_util.dumps(doc, json_options=json_util.CANONICAL_JSON_OPTIONS) + "\n")
        return len(docs)


def build_source(cfg, dbutils=None) -> Source:
    """Cria a origem conforme pipeline_config.yaml (origem.modo)."""
    if cfg.modo_origem == "mongodb":
        if dbutils is None:
            raise ValueError("modo mongodb precisa do dbutils para ler o secret")
        uri = dbutils.secrets.get(scope=cfg.secret_scope, key=cfg.secret_key)
        return MongoSource(uri, cfg.database, cfg.server_selection_timeout_ms)
    return FileSource(cfg.dump_path)
