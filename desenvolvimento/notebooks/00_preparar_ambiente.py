# Databricks notebook source
# MAGIC %md
# MAGIC # Preparar o ambiente do projeto
# MAGIC
# MAGIC Execute uma vez após criar sua conta Databricks Free Edition. Este notebook
# MAGIC prepara o catálogo, os schemas e o Volume gerenciado usados pelo projeto.
# MAGIC A conta Free Edition já cria o workspace, o compute serverless e o storage
# MAGIC padrão; não é necessário criar infraestrutura em AWS, Azure ou Google Cloud.

# COMMAND ----------

catalogo = "meucatalogo"
schemas = ("bronze", "quarantine", "landing")
volume = "files"

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalogo}`")
    for esquema in schemas:
        spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS `{catalogo}`.`{esquema}`"
        )
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS `{catalogo}`.`landing`.`{volume}`"
    )
except Exception as erro:
    raise RuntimeError(
        "Não foi possível preparar o Unity Catalog. Confirme que o workspace "
        "está conectado ao Unity Catalog e que sua conta pode criar catálogo, "
        "schemas e volumes. Detalhe original: "
        f"{type(erro).__name__}: {erro}"
    ) from erro

print("Ambiente criado ou já existente:")
print(f"Catálogo: {catalogo}")
print("Schemas: " + ", ".join(f"{catalogo}.{esquema}" for esquema in schemas))
print(f"Volume: /Volumes/{catalogo}/landing/{volume}")

display(spark.sql(f"SHOW SCHEMAS IN `{catalogo}`"))
display(spark.sql(f"SHOW VOLUMES IN `{catalogo}`.`landing`"))
