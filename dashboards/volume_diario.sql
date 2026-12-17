SELECT
    CAST(CAST(start_time AS DATE) AS STRING) AS dia,
    count(*) AS execucoes,
    coalesce(sum(qtd_lida_origem), 0) AS lidos,
    coalesce(sum(qtd_gravada_destino), 0) AS gravados,
    round(avg(duracao_seg), 2) AS duracao_media_seg,
    round(100.0 * count_if(status = 'FAILED') / count(*), 2) AS taxa_falha_percentual
FROM mflix.control.control_ingestion_log
GROUP BY CAST(start_time AS DATE)
ORDER BY dia DESC;
