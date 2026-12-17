"""Validação do Landing e reconciliação de chaves da Bronze."""

import json


def record_hash(raw_json):
    from pyspark.sql import functions as F

    return F.sha2(raw_json, 256)


def landing_error(line, watermark_field):
    try:
        envelope = json.loads(line)
    except (ValueError, TypeError):
        return "JSONL_INVALIDO"
    if not isinstance(envelope, dict):
        return "JSONL_INVALIDO"
    try:
        source_id = json.loads(envelope.get("_source_id"))
    except (ValueError, TypeError):
        return "ID_INVALIDO"
    if source_id is None:
        return "ID_INVALIDO"
    try:
        document = json.loads(envelope.get("raw_json"))
    except (ValueError, TypeError):
        return "DOCUMENTO_INVALIDO"
    if not isinstance(document, dict):
        return "DOCUMENTO_INVALIDO"
    if "_id" not in document or document["_id"] != source_id:
        return "ID_DIVERGENTE"
    if watermark_field:
        date = document.get(watermark_field)
        date = date.get("$date") if isinstance(date, dict) else None
        millis = date.get("$numberLong") if isinstance(date, dict) else None
        try:
            if not isinstance(millis, str) or not -(2**63) <= int(millis) < 2**63:
                return "WATERMARK_INVALIDA"
        except ValueError:
            return "WATERMARK_INVALIDA"
    return None


def reconcile(spark, collection, bronze):
    from bson import json_util
    from pyspark.sql import functions as F

    # A auditoria usa apenas chaves da origem, sem carregar os documentos.
    with collection.find({}, {"_id": 1}).batch_size(1000) as cursor:
        keys = [
            (json_util.dumps(doc["_id"], json_options=json_util.CANONICAL_JSON_OPTIONS),)
            for doc in cursor
        ]
    source = spark.createDataFrame(keys, "_source_id STRING")
    valid = bronze.where(F.col("_source_id").isNotNull())
    ids = valid.select("_source_id").distinct()
    counts = valid.agg(
        F.count("*").alias("rows"),
        F.countDistinct("_source_id").alias("ids"),
        F.countDistinct(F.struct("_source_id", "_record_hash")).alias("versions"),
    ).first()
    return {
        "origem_acumulada": len(keys),
        "bronze_acumulada": bronze.count(),
        "ids_bronze": counts.ids,
        "somente_origem": source.join(ids, "_source_id", "left_anti").count(),
        "somente_bronze": ids.join(source, "_source_id", "left_anti").count(),
        "versoes_adicionais": counts.versions - counts.ids,
        "pares_duplicados": counts.rows - counts.versions,
    }
