-- Databricks notebook source
create catalog meu_catalog

-- COMMAND ----------

create schema meu_catalog.landing

-- COMMAND ----------

create volume meu_catalog.landing.olist

-- COMMAND ----------

create volume meu_catalog.landing.postgres

-- COMMAND ----------


-- COMMAND ----------

-- Configure a conexão PostgreSQL separadamente com secrets do ambiente.