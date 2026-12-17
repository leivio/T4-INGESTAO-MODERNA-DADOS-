"""Normalização de filmes a partir da Bronze como Extended JSON."""

import math
from decimal import Decimal

from bson import Decimal128, json_util

from src.config import TABLE_NAME


FIELDS = (
    ("title", "STRING"), ("year", "BIGINT"), ("imdb_rating", "DOUBLE"),
    ("imdb_votes", "BIGINT"), ("imdb_id", "BIGINT"),
    ("tomatoes_viewer_rating", "DOUBLE"), ("tomatoes_viewer_reviews", "BIGINT"),
    ("tomatoes_viewer_meter", "BIGINT"), ("tomatoes_critic_rating", "DOUBLE"),
    ("tomatoes_critic_reviews", "BIGINT"), ("tomatoes_critic_meter", "BIGINT"),
    ("tomatoes_fresh", "BIGINT"), ("tomatoes_rotten", "BIGINT"),
    ("cast_members", "ARRAY<STRING>"), ("genres", "ARRAY<STRING>"),
    ("quality_issues", "ARRAY<STRING>"),
)


def normalize_movie(raw_json):
    movie = json_util.loads(raw_json)
    issues = []

    def source(path):
        node = movie
        for part in path.split("."):
            if node is None:
                return None
            if not isinstance(node, dict):
                issues.append(path)
                return None
            node = node.get(part)
        return node

    def text(path):
        value = source(path)
        if value is None:
            return None
        if isinstance(value, str):
            return value.strip() or None
        issues.append(path)
        return None

    def number(path, integer=False):
        value = source(path)
        if value is None:
            return None
        try:
            if isinstance(value, Decimal128):
                value = value.to_decimal()
            if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
                raise ValueError
            parsed = Decimal(str(value).strip())
            if not parsed.is_finite():
                raise ValueError
            if integer:
                if not -(2**63) <= parsed < 2**63 or parsed != parsed.to_integral_value():
                    raise ValueError
                return int(parsed)
            result = float(parsed)
            if not math.isfinite(result):
                raise ValueError
            return result
        except (ValueError, ArithmeticError):
            issues.append(path)
            return None

    def members(path):
        values = source(path)
        if values is None:
            return []
        if not isinstance(values, list):
            issues.append(path)
            return []
        if any(not isinstance(value, str) or not value.strip() for value in values):
            issues.append(path)
        return list(dict.fromkeys(value.strip() for value in values if isinstance(value, str) and value.strip()))

    return (
        text("title"), number("year", integer=True), number("imdb.rating"),
        number("imdb.votes", integer=True), number("imdb.id", integer=True),
        number("tomatoes.viewer.rating"), number("tomatoes.viewer.numReviews", integer=True),
        number("tomatoes.viewer.meter", integer=True), number("tomatoes.critic.rating"),
        number("tomatoes.critic.numReviews", integer=True), number("tomatoes.critic.meter", integer=True),
        number("tomatoes.fresh", integer=True), number("tomatoes.rotten", integer=True),
        members("cast"), members("genres"), issues,
    )


def latest_movies(bronze):
    from pyspark.sql import Window, functions as F

    order = Window.partitionBy("_source_id").orderBy(F.desc("_ingestion_timestamp"), F.desc("_record_hash"))
    return bronze.withColumn("_rank", F.row_number().over(order)).where(F.col("_rank") == 1).drop("_rank")


def normalize_rows(latest):
    from pyspark.sql import functions as F

    struct = ", ".join(f"{name}:{dtype}" for name, dtype in FIELDS)
    parse = F.udf(normalize_movie, f"STRUCT<{struct}>")
    return latest.select("_source_id", "_record_hash", "_ingestion_timestamp", parse("raw_json").alias("movie")).select("*", "movie.*").drop("movie")


def publish_movies(spark, source, namespace):
    target = f"{namespace}.movies_versions"
    if not TABLE_NAME.fullmatch(source) or not TABLE_NAME.fullmatch(target):
        raise ValueError("Informe nomes válidos de catálogo, schema e tabela")

    keys = ["_source_id", "_record_hash"]
    ddl = ", ".join(f"{name} {dtype}" for name, dtype in FIELDS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} (_source_id STRING, _record_hash STRING, _ingestion_timestamp TIMESTAMP, {ddl}) USING DELTA")
    candidate = latest_movies(spark.table(source)).join(spark.table(target).select(*keys), keys, "left_anti")
    normalize_rows(candidate).createOrReplaceTempView("t4_movie_candidates")
    spark.sql(f"""
        MERGE INTO {target} AS t
        USING t4_movie_candidates AS s
        ON t._source_id = s._source_id AND t._record_hash = s._record_hash
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    spark.sql(f"""
        CREATE OR REPLACE VIEW {namespace}.movies AS
        SELECT * EXCEPT (_rank)
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY _source_id ORDER BY _ingestion_timestamp DESC, _record_hash DESC
            ) AS _rank
            FROM {target}
        )
        WHERE _rank = 1
    """)
    for view, array, column in [
        ("movie_cast", "cast_members", "cast_member"),
        ("movie_genres", "genres", "genre"),
    ]:
        spark.sql(f"""
            CREATE OR REPLACE VIEW {namespace}.{view} AS
            SELECT _source_id, EXPLODE({array}) AS {column}
            FROM {namespace}.movies
        """)
