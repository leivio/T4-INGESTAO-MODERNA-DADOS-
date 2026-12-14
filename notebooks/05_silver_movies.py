# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Bônus: Silver de `movies` e `comments`
# MAGIC
# MAGIC A Bronze guarda o JSON bruto. Aqui é onde o schema é aplicado (mesma ideia da aula: schema explícito,
# MAGIC `from_json`, achatamento de structs) e onde cada filme fica com **a versão mais recente** por `_source_id`.
# MAGIC
# MAGIC - `silver.movies`: 1 linha por filme, `imdb` e `tomatoes` achatados, `imdb_rating` tolerante a `""`.
# MAGIC - `silver.movie_genres` e `silver.movie_cast`: arrays explodidos (1 linha por filme × gênero/ator).
# MAGIC - `silver.comments`: tipado e ligado ao filme.
# MAGIC
# MAGIC Recriado inteiro a cada execução (`CREATE OR REPLACE`): a Silver é derivada, a fonte da verdade é a Bronze.

# COMMAND ----------

# MAGIC %pip install pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.abspath("../src"))
from mflix_ingestion.config import load_all

cfg, colecoes = load_all(os.path.abspath("../config"))
por_nome = {c.collection: c for c in colecoes}
SILVER = f"{cfg.catalog}.silver"

# COMMAND ----------

# Schema explícito (não inferido). Campos numéricos que às vezes vêm como "" na origem
# entram como STRING e são convertidos com try_cast, para não virar tudo nulo.
SCHEMA_MOVIE = """
    _id STRING, title STRING, year STRING, runtime STRING, released STRING, rated STRING, type STRING,
    plot STRING, genres ARRAY<STRING>, cast ARRAY<STRING>, directors ARRAY<STRING>,
    countries ARRAY<STRING>, languages ARRAY<STRING>, num_mflix_comments STRING, lastupdated STRING,
    imdb STRUCT<rating: STRING, votes: STRING, id: STRING>,
    tomatoes STRUCT<viewer: STRUCT<rating: STRING, numReviews: STRING, meter: STRING>,
                    critic: STRUCT<rating: STRING, numReviews: STRING, meter: STRING>>
"""

ultima_versao = Window.partitionBy("_source_id").orderBy(F.col("_ingestion_timestamp").desc())

movies = (
    spark.table(cfg.bronze_table(por_nome["movies"]))
    .where("_quarantine_reason IS NULL")
    .withColumn("_rn", F.row_number().over(ultima_versao)).where("_rn = 1")
    .select("_source_id", "_ingestion_timestamp", F.from_json("payload", SCHEMA_MOVIE).alias("m"))
    .select(
        F.col("_source_id").alias("movie_id"),
        F.col("m.title").alias("title"),
        F.expr("try_cast(m.year AS INT)").alias("year"),
        F.expr("try_cast(m.runtime AS INT)").alias("runtime_min"),
        F.to_date(F.substring("m.released", 1, 10)).alias("released"),
        "m.rated", "m.type", "m.plot", "m.genres", "m.directors", "m.countries", "m.languages",
        F.expr("try_cast(m.num_mflix_comments AS INT)").alias("num_mflix_comments"),
        F.expr("try_cast(m.imdb.rating AS DOUBLE)").alias("imdb_rating"),
        F.expr("try_cast(m.imdb.votes AS BIGINT)").alias("imdb_votes"),
        F.expr("try_cast(m.tomatoes.viewer.rating AS DOUBLE)").alias("tomatoes_viewer_rating"),
        F.expr("try_cast(m.tomatoes.critic.rating AS DOUBLE)").alias("tomatoes_critic_rating"),
        F.col("m.lastupdated").alias("lastupdated"),
        F.col("m.cast").alias("cast"),
        F.col("_ingestion_timestamp").alias("_bronze_ingestion_timestamp"),
    )
)
movies.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.movies")

m = spark.table(f"{SILVER}.movies")
m.select("movie_id", "title", F.explode("genres").alias("genre")) \
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.movie_genres")
m.select("movie_id", "title", F.posexplode("cast").alias("ordem", "ator")) \
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.movie_cast")

# COMMAND ----------

SCHEMA_COMMENT = "_id STRING, name STRING, email STRING, movie_id STRING, text STRING, date STRING"

comments = (
    spark.table(cfg.bronze_table(por_nome["comments"]))
    .where("_quarantine_reason IS NULL")
    .withColumn("_rn", F.row_number().over(ultima_versao)).where("_rn = 1")
    .select(F.from_json("payload", SCHEMA_COMMENT).alias("c"), "_ingestion_timestamp")
    .select(F.col("c._id").alias("comment_id"), F.col("c.movie_id").alias("movie_id"), "c.name", "c.email",
            "c.text", F.to_timestamp("c.date").alias("comment_date"),
            F.col("_ingestion_timestamp").alias("_bronze_ingestion_timestamp"))
)
comments.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.comments")

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'movies' AS tabela, COUNT(*) AS linhas FROM {SILVER}.movies
    UNION ALL SELECT 'movie_genres', COUNT(*) FROM {SILVER}.movie_genres
    UNION ALL SELECT 'movie_cast', COUNT(*) FROM {SILVER}.movie_cast
    UNION ALL SELECT 'comments', COUNT(*) FROM {SILVER}.comments
"""))

# COMMAND ----------

# Exemplo de uso: gêneros mais bem avaliados no IMDb (mínimo de 100 filmes)
display(spark.sql(f"""
    SELECT g.genre, COUNT(*) AS filmes, ROUND(AVG(m.imdb_rating), 2) AS nota_media
    FROM {SILVER}.movie_genres g JOIN {SILVER}.movies m USING (movie_id)
    WHERE m.imdb_rating IS NOT NULL
    GROUP BY g.genre HAVING COUNT(*) >= 100
    ORDER BY nota_media DESC
"""))
