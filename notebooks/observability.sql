-- Databricks notebook source
SELECT
    COUNT(DISTINCT _ingestion_id) AS total_execucoes,
    COUNT(*) AS cargas_processadas,
    COUNT(DISTINCT collection) AS total_colecoes,
    SUM(qtd_lida_origem) AS total_lidos,
    SUM(qtd_gravada_destino) AS total_gravados,
    ROUND(
        100.0 * COUNT_IF(status = 'SUCCESS') / COUNT(*),
        2
    ) AS taxa_sucesso_pct,
    ROUND(AVG(duracao_seg), 2) AS duracao_media_seg
FROM bronze.sample_mflix.control_ingestion_log;

-- COMMAND ----------

SELECT
    collection,
    COUNT(*) AS total_cargas,
    SUM(qtd_lida_origem) AS registros_lidos,
    SUM(qtd_gravada_destino) AS registros_gravados,
    ROUND(AVG(duracao_seg), 2) AS duracao_media_seg,
    ROUND(MAX(duracao_seg), 2) AS duracao_maxima_seg,
    COUNT_IF(status <> 'SUCCESS' OR status IS NULL) AS falhas
FROM bronze.sample_mflix.control_ingestion_log
GROUP BY collection
ORDER BY registros_gravados DESC;

-- COMMAND ----------

SELECT
    DATE(start_time) AS dia,
    COUNT(DISTINCT _ingestion_id) AS execucoes,
    COUNT(*) AS total_cargas,
    SUM(qtd_lida_origem) AS registros_lidos,
    SUM(qtd_gravada_destino) AS registros_gravados,
    ROUND(AVG(duracao_seg), 2) AS duracao_media_seg,
    ROUND(
        100.0 * COUNT_IF(status <> 'SUCCESS' OR status IS NULL)
        / COUNT(*),
        2
    ) AS taxa_falha_pct
FROM bronze.sample_mflix.control_ingestion_log
GROUP BY DATE(start_time)
ORDER BY dia;

-- COMMAND ----------

SELECT
    _ingestion_id,
    collection,
    load_type,
    watermark_inicial,
    watermark_final,
    qtd_lida_origem,
    qtd_gravada_destino,
    qtd_ja_existente,
    qtd_destino_acumulada,
    ROUND(duracao_seg, 2) AS duracao_seg,
    status,
    mensagem_erro,
    start_time,
    end_time
FROM bronze.sample_mflix.control_ingestion_log
ORDER BY start_time DESC;

-- COMMAND ----------

SELECT
    collection AS Colecao,
    qtd_esperada_origem AS Esperados,
    qtd_lida_origem AS Lidos,
    qtd_gravada_destino AS Gravados,
    qtd_ja_existente AS Existentes,
    qtd_reconciliada AS Reconciliados,
    status AS Status
FROM bronze.sample_mflix.control_ingestion_log
ORDER BY start_time, collection;

-- COMMAND ----------

SELECT
    collection AS Colecao,
    qtd_origem_acumulada AS Origem,
    qtd_destino_acumulada AS Bronze,
    pct_nulos_source_id AS Nulos_pct,
    qtd_ids_duplicados_lote AS Duplicados,
    qtd_quarentena AS Quarentena,
    status AS Status
FROM bronze.sample_mflix.control_ingestion_log
ORDER BY start_time, collection;