import datetime as dt
import json

import pytest
from bson import ObjectId

from mflix_ingestion import utils


def test_watermark_date_ida_e_volta():
    valor = dt.datetime(2017, 3, 9, 14, 5, 7, 142000)
    texto = utils.watermark_to_str(valor, "date")
    assert texto == "2017-03-09T14:05:07.142000"
    assert utils.watermark_from_str(texto, "date") == valor


def test_watermark_date_ordem_alfabetica_igual_a_cronologica():
    a = utils.watermark_to_str(dt.datetime(2017, 3, 9, 14, 5, 7), "date")
    b = utils.watermark_to_str(dt.datetime(2017, 3, 9, 14, 5, 7, 1), "date")
    assert a < b  # largura fixa: sem microssegundos não fica "menor" por acidente


def test_watermark_string_e_tipo_invalido():
    assert utils.watermark_to_str("2015-08-26 00:03:50.133000000", "string") == "2015-08-26 00:03:50.133000000"
    with pytest.raises(ValueError):
        utils.watermark_to_str("x", "inteiro")
    with pytest.raises(TypeError):
        utils.watermark_to_str("2017-01-01", "date")


def test_filtro_incremental_usa_gt_estrito():
    f = utils.build_incremental_filter("date", "2017-03-09T14:05:07.000000", "date")
    assert f == {"date": {"$gt": dt.datetime(2017, 3, 9, 14, 5, 7)}}
    assert utils.build_incremental_filter("date", None, "date") == {}
    assert utils.build_incremental_filter(None, "x", "string") == {}


def test_max_watermark_ignora_nulo_e_tipo_diferente():
    assert utils.max_watermark(None, 3) == 3
    assert utils.max_watermark(5, None) == 5
    assert utils.max_watermark(5, 7) == 7
    assert utils.max_watermark(5, "x") == 5


def test_doc_to_json_converte_tipos_bson():
    oid = ObjectId("5a9427648b0beebeb69579cc")
    linha = utils.doc_to_json({"_id": oid, "date": dt.datetime(2012, 3, 26, 23, 20, 16), "nome": "Ação"})
    assert json.loads(linha) == {"_id": "5a9427648b0beebeb69579cc", "date": "2012-03-26T23:20:16", "nome": "Ação"}
    assert "Ação" in linha  # ensure_ascii=False preserva acentos


def test_nome_de_arquivo_da_landing():
    ts = dt.datetime(2026, 12, 12, 10, 30, 0)
    iid = "0f8fad5b-d9cb-469f-a165-70867728950e"
    nome = utils.landing_file_name("embedded_movies", ts, iid, "incremental", 3)
    assert nome == f"embedded_movies_20261212T103000_{iid}_incremental_part0003.jsonl"
    assert utils.parse_landing_file_name(nome) == {
        "collection": "embedded_movies", "ts": "20261212T103000", "ingestion_id": iid,
        "load_type": "incremental", "part": "0003"}
    assert utils.parse_landing_file_name("lixo.jsonl") is None


def test_regex_spark_equivale_a_regex_python():
    import re
    nome = utils.landing_file_name("movies", dt.datetime(2026, 1, 2, 3, 4, 5),
                                   "0f8fad5b-d9cb-469f-a165-70867728950e", "full", 1)
    m = re.match(utils.LANDING_FILE_REGEX_SPARK, nome)
    assert m.groups() == ("movies", "20260102T030405", "0f8fad5b-d9cb-469f-a165-70867728950e", "full", "0001")


def test_retry_repete_so_excecoes_de_rede():
    chamadas = {"n": 0}

    def instavel():
        chamadas["n"] += 1
        if chamadas["n"] < 3:
            raise ConnectionError("caiu")
        return "ok"

    esperas = []
    assert utils.with_retry(instavel, (ConnectionError,), max_retries=3, backoff_base_seg=2,
                            sleep=esperas.append) == "ok"
    assert esperas == [2, 4]  # backoff exponencial

    with pytest.raises(ValueError):
        utils.with_retry(lambda: (_ for _ in ()).throw(ValueError("bug")), (ConnectionError,), sleep=lambda s: None)


def test_retry_desiste_depois_do_limite():
    def sempre_falha():
        raise ConnectionError("fora do ar")

    with pytest.raises(ConnectionError):
        utils.with_retry(sempre_falha, (ConnectionError,), max_retries=2, sleep=lambda s: None)
