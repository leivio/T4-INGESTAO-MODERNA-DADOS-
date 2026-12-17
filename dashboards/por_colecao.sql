WITH classified AS (
    SELECT *,
           row_number() OVER (PARTITION BY collection ORDER BY start_time DESC, _ingestion_id DESC) AS posicao
    FROM mflix.control.control_ingestion_log
)
SELECT
    collection AS colecao,
    CAST(max(start_time) AS STRING) AS ultima_execucao,
    max(CASE WHEN posicao = 1 THEN status END) AS ultimo_status,
    round(avg(duracao_seg), 2) AS duracao_media_seg,
    coalesce(sum(chaves_nulas_lote), 0) AS nulos_medidos,
    coalesce(sum(duplicados_lote), 0) AS duplicados_medidos,
    coalesce(sum(qtd_ausente_destino), 0) AS ausentes_medidos,
    count(qtd_preparada) AS lotes_com_metricas
FROM classified
GROUP BY collection
ORDER BY colecao;
