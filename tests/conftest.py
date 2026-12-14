import os
import sys

import pytest

RAIZ = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(RAIZ, "src"))

from mflix_ingestion.config import CollectionConfig, PipelineConfig  # noqa: E402


@pytest.fixture
def cfg(tmp_path):
    return PipelineConfig(
        catalog="teste", landing_schema="landing", landing_volume="mflix", bronze_schema="bronze",
        control_table="control_ingestion_log", modo_origem="arquivo", database="sample_mflix",
        secret_scope="conn-db", secret_key="cnn", dump_path=str(tmp_path / "dump"),
        source_path_label_mongodb="mongodb", source_path_label_arquivo="arquivo_dump",
        batch_size=2, docs_por_arquivo=2, max_retries=2, backoff_base_seg=0.0,
    )


@pytest.fixture
def col_comments():
    return CollectionConfig(database="sample_mflix", collection="comments", modo_carga="incremental",
                            destino="comments", campo_watermark="date", tipo_watermark="date")


@pytest.fixture
def col_users():
    return CollectionConfig(database="sample_mflix", collection="users", modo_carga="full",
                            destino="users", projecao_excluir=("password",))
