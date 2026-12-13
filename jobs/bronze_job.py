# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "pyyaml",
# ]
# ///
import sys
from pathlib import Path
from pyspark.sql import functions as F

dbutils.widgets.text("project_root", "")
dbutils.widgets.text("config_file", "collections.json")
dbutils.widgets.text("collection", "all")
dbutils.widgets.text("ingestion_id", "")

root = dbutils.widgets.get("project_root").strip()
config_file = dbutils.widgets.get("config_file")
collection = dbutils.widgets.get("collection")
run_id = dbutils.widgets.get("ingestion_id").strip()

assert root.startswith("/Workspace/"), "Caminho inválido."
assert Path(root).exists(), "Pasta não encontrada."
assert run_id, "Informe ingestion_id da execução a validar."

if root not in sys.path:
    sys.path.insert(0, root)

from src.configuration import read_config

cfg = read_config(root, config_file, collection)

logs = (
    spark.table(cfg["control_table"])
    .filter(F.col("_ingestion_id") == run_id)
)

display(logs.orderBy("collection"))

esperadas = {
    spec["collection"]
    for spec in cfg["collections"]
}

registradas = {
    row["collection"]
    for row in logs.select("collection").distinct().collect()
}

assert logs.count() == len(esperadas), \
    "Quantidade de logs divergente."

assert registradas == esperadas, \
    f"Coleções divergentes. Esperadas: {esperadas}. Encontradas: {registradas}."

assert logs.filter(
    ~F.col("status").eqNullSafe("SUCCESS")
).count() == 0, "Existem coleções com falha."

print("Configurações carregadas com sucesso!")
print("Ingestion ID:", run_id)
print("Coleção selecionada:", collection)
print("Coleções esperadas:", sorted(esperadas))
print("Coleções registradas:", sorted(registradas))
print("Tabela de controle validada com sucesso!")

# COMMAND ----------

required = {
    "_source_id",
    "_record_hash",
    "body",
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_path",
    "_load_type",
    "_ingestion_date",
    "_source_watermark",
    "_rescue_bson_base64",
    "_quarantine_reason"
}

not_null = [
    "_source_id",
    "_record_hash",
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_path",
    "_load_type",
    "_ingestion_date"
]

for spec in cfg["collections"]:

    destino = spec["destino"]
    df = spark.table(destino)

    assert required <= set(df.columns), \
        f"{destino}: colunas obrigatórias ausentes."

    null_condition = F.lit(False)

    for column in not_null:
        null_condition = (
            null_condition | F.col(column).isNull()
        )

    assert df.filter(null_condition).count() == 0, \
        f"{destino}: metadados obrigatórios nulos."

    assert df.filter(
        ~F.col("_load_type").isin("full", "incremental")
    ).count() == 0, \
        f"{destino}: tipo de carga inválido."

    assert df.groupBy(
        "_source_id",
        "_record_hash"
    ).count().filter("count > 1").count() == 0, \
        f"{destino}: registros duplicados."

    assert df.filter(
        F.col("body").isNull() &
        F.col("_rescue_bson_base64").isNull()
    ).count() == 0, \
        f"{destino}: documentos não preservados."

    detail = spark.sql(
        f"DESCRIBE DETAIL {destino}"
    ).first()

    assert detail["format"] == "delta", \
        f"{destino}: formato inválido."

    assert detail["partitionColumns"] == ["_ingestion_date"], \
        f"{destino}: particionamento inválido."

    print(spec["collection"], "OK")

print("\nTodas as validações foram aprovadas!")