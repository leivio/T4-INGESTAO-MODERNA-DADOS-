import datetime as dt
import json
import os

import mongomock
import pytest
from bson import ObjectId, json_util

from mflix_ingestion.extractor import Extractor
from mflix_ingestion.sources import FileSource, MongoSource, SourceNotAvailable
from mflix_ingestion.utils import parse_landing_file_name

IID = "0f8fad5b-d9cb-469f-a165-70867728950e"


def _comentario(i, dia):
    return {"_id": ObjectId(), "name": f"Pessoa {i}", "text": "ok",
            "date": dt.datetime(2017, 1, dia, 10, 0, 0)}


def _gravar_dump(pasta, nome, docs):
    os.makedirs(pasta, exist_ok=True)
    with open(os.path.join(pasta, nome), "w", encoding="utf-8") as f:
        for d in docs:
            f.write(json_util.dumps(d, json_options=json_util.CANONICAL_JSON_OPTIONS) + "\n")


def _linhas(arquivos):
    return [json.loads(l) for a in arquivos for l in open(a, encoding="utf-8")]


# ------------------------------------------------------------------ FileSource
def test_filesource_le_extended_json_com_tipos_bson(cfg):
    _gravar_dump(cfg.dump_path, "comments.json", [_comentario(1, 1)])
    doc = next(FileSource(cfg.dump_path).find("comments", {}, None, 10))
    assert isinstance(doc["_id"], ObjectId) and isinstance(doc["date"], dt.datetime)


def test_filesource_filtro_gt_e_projecao(cfg):
    _gravar_dump(cfg.dump_path, "users.json", [{"_id": ObjectId(), "name": "A", "password": "hash-falso-de-teste"}])
    _gravar_dump(cfg.dump_path, "comments.json", [_comentario(i, i) for i in range(1, 6)])
    src = FileSource(cfg.dump_path)
    assert src.count("comments", {"date": {"$gt": dt.datetime(2017, 1, 3, 10)}}) == 2
    assert "password" not in next(src.find("users", {}, {"password": 0}, 10))


def test_filesource_nao_mistura_colecoes_com_prefixo_parecido(cfg):
    _gravar_dump(cfg.dump_path, "movies.json", [{"_id": ObjectId(), "t": "a"}])
    _gravar_dump(cfg.dump_path, "embedded_movies.json", [{"_id": ObjectId(), "t": "b"}] * 2)
    assert FileSource(cfg.dump_path).count("movies") == 1


def test_filesource_le_array_json(cfg):
    os.makedirs(cfg.dump_path)
    with open(os.path.join(cfg.dump_path, "theaters.json"), "w") as f:
        f.write(json_util.dumps([{"_id": ObjectId(), "theaterId": 1}, {"_id": ObjectId(), "theaterId": 2}]))
    assert FileSource(cfg.dump_path).count("theaters") == 2


def test_filesource_insert_simula_novos_documentos(cfg):
    _gravar_dump(cfg.dump_path, "comments.json", [_comentario(1, 1)])
    src = FileSource(cfg.dump_path)
    src.insert("comments", [_comentario(9, 20)])
    assert src.count("comments") == 2


def test_filesource_sem_arquivo(cfg):
    with pytest.raises(SourceNotAvailable):
        FileSource(cfg.dump_path).count("sessions")


# ------------------------------------------------------------------ MongoSource (mongomock)
def test_mongosource_com_mongomock():
    cliente = mongomock.MongoClient()
    cliente["sample_mflix"]["comments"].insert_many([_comentario(i, i) for i in range(1, 4)])
    src = MongoSource(uri="", database="sample_mflix", client=cliente)
    assert src.count("comments") == 3
    filtro = {"date": {"$gt": dt.datetime(2017, 1, 2, 10)}}
    assert len(list(src.find("comments", filtro, {"text": 0}, batch_size=2))) == 1
    assert src.insert("comments", [_comentario(7, 7)]) == 1


# ------------------------------------------------------------------ Extractor
def test_extracao_full_divide_em_arquivos_e_calcula_watermark(cfg, col_comments, tmp_path):
    _gravar_dump(cfg.dump_path, "comments.json", [_comentario(i, i) for i in range(1, 6)])
    ext = Extractor(FileSource(cfg.dump_path), cfg, log=lambda m: None, landing_root=str(tmp_path / "landing"))
    r = ext.extract(col_comments, IID, watermark_inicial=None)

    assert r.status == "EXTRACTED" and r.load_type == "full"
    assert r.qtd_lida_origem == 5 and r.qtd_total_origem == 5
    assert len(r.arquivos) == 3  # docs_por_arquivo = 2 -> 2 + 2 + 1
    assert all(parse_landing_file_name(os.path.basename(a))["ingestion_id"] == IID for a in r.arquivos)
    assert r.watermark_final == "2017-01-05T10:00:00.000000"
    assert len(_linhas(r.arquivos)) == 5
    assert not any(a.endswith(".tmp") for a in os.listdir(tmp_path / "landing" / "comments"))


def test_incremental_sem_novidades_le_zero(cfg, col_comments, tmp_path):
    _gravar_dump(cfg.dump_path, "comments.json", [_comentario(i, i) for i in range(1, 6)])
    ext = Extractor(FileSource(cfg.dump_path), cfg, log=lambda m: None, landing_root=str(tmp_path / "landing"))
    r = ext.extract(col_comments, IID, watermark_inicial="2017-01-05T10:00:00.000000")
    assert r.load_type == "incremental" and r.qtd_lida_origem == 0 and r.arquivos == []
    assert r.watermark_final == "2017-01-05T10:00:00.000000"  # sem dado novo, watermark não muda


def test_incremental_com_dados_novos_le_so_os_novos(cfg, col_comments, tmp_path):
    _gravar_dump(cfg.dump_path, "comments.json", [_comentario(i, i) for i in range(1, 6)])
    src = FileSource(cfg.dump_path)
    src.insert("comments", [_comentario(8, 20), _comentario(9, 21)])
    ext = Extractor(src, cfg, log=lambda m: None, landing_root=str(tmp_path / "landing"))
    r = ext.extract(col_comments, IID, watermark_inicial="2017-01-05T10:00:00.000000")
    assert r.qtd_lida_origem == 2 and r.qtd_total_origem == 7
    assert r.watermark_final == "2017-01-21T10:00:00.000000"


def test_projecao_exclui_campo_sensivel(cfg, col_users, tmp_path):
    _gravar_dump(cfg.dump_path, "users.json", [{"_id": ObjectId(), "name": "Ned", "password": "hash-falso-de-teste"}])
    ext = Extractor(FileSource(cfg.dump_path), cfg, log=lambda m: None, landing_root=str(tmp_path / "landing"))
    r = ext.extract(col_users, IID, None)
    assert "password" not in _linhas(r.arquivos)[0]


def test_colecao_vazia_nao_quebra(cfg, tmp_path):
    from mflix_ingestion.config import CollectionConfig
    _gravar_dump(cfg.dump_path, "sessions.json", [])
    col = CollectionConfig(database="sample_mflix", collection="sessions", modo_carga="full", destino="sessions")
    r = Extractor(FileSource(cfg.dump_path), cfg, log=lambda m: None,
                  landing_root=str(tmp_path / "landing")).extract(col, IID, None)
    assert r.status == "EXTRACTED" and r.qtd_lida_origem == 0 and r.arquivos == []


def test_origem_ausente_vira_failed_sem_excecao(cfg, col_users, tmp_path):
    r = Extractor(FileSource(cfg.dump_path), cfg, log=lambda m: None,
                  landing_root=str(tmp_path / "landing")).extract(col_users, IID, None)
    assert r.status == "FAILED" and "nenhum arquivo" in r.mensagem_erro


def test_falha_de_rede_no_meio_repete_sem_duplicar_arquivos(cfg, col_comments, tmp_path):
    """1a tentativa cai depois de gravar 1 arquivo; o retry precisa apagar esse arquivo."""
    docs = [_comentario(i, i) for i in range(1, 6)]

    class Instavel(FileSource):
        tentativas = 0

        @property
        def retryable_exceptions(self):
            return (ConnectionError,)

        def find(self, collection, filtro, projection, batch_size):
            Instavel.tentativas += 1
            for n, d in enumerate(docs, 1):
                if Instavel.tentativas == 1 and n == 4:
                    raise ConnectionError("rede caiu")
                yield d

        def count(self, collection, filtro=None):
            return len(docs)

    ext = Extractor(Instavel(cfg.dump_path), cfg, log=lambda m: None, landing_root=str(tmp_path / "landing"))
    r = ext.extract(col_comments, IID, None)
    assert r.status == "EXTRACTED" and Instavel.tentativas == 2
    assert len(_linhas(r.arquivos)) == 5
    assert len(os.listdir(tmp_path / "landing" / "comments")) == 3


def test_filesource_aceita_nome_do_hugging_face(cfg):
    _gravar_dump(cfg.dump_path, "sample_mflix.embedded_movies.json", [{"_id": ObjectId(), "t": 1}])
    _gravar_dump(cfg.dump_path, "movies.json", [{"_id": ObjectId()}] * 3)
    src = FileSource(cfg.dump_path)
    assert src.count("embedded_movies") == 1 and src.count("movies") == 3


def test_filesource_cria_id_estavel_para_documento_sem_id(cfg):
    """Dump sem _id (export do Hugging Face): o FileSource cria o _id como o MongoDB faria,
    sempre o mesmo para o mesmo documento, e documentos iguais recebem ids diferentes."""
    _gravar_dump(cfg.dump_path, "sample_mflix.embedded_movies.json", [{"title": "A"}, {"title": "A"}, {"title": "B"}])
    src = FileSource(cfg.dump_path)
    leitura1 = list(src.find("embedded_movies", {}, None, 10))
    leitura2 = list(src.find("embedded_movies", {}, None, 10))
    ids = [d["_id"] for d in leitura1]
    assert all(isinstance(i, ObjectId) for i in ids) and len(set(ids)) == 3
    assert ids == [d["_id"] for d in leitura2]


def test_filesource_preserva_id_existente(cfg):
    oid = ObjectId()
    _gravar_dump(cfg.dump_path, "users.json", [{"_id": oid, "name": "A"}])
    assert next(FileSource(cfg.dump_path).find("users", {}, None, 10))["_id"] == oid
