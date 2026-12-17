-- Databricks notebook source
create catalog meu_catalog

-- COMMAND ----------

create schema meu_catalog.landing

-- COMMAND ----------

create volume meu_catalog.landing.olist

-- COMMAND ----------

create volume meu_catalog.landing.postgres

-- COMMAND ----------

-- <usuario removido - use secrets>
-- <senha removida - use secrets>

-- COMMAND ----------

-- postgresql://<usuario>:<senha>@<host>/<db>?sslmode=require&channel_binding=require