SELECT
    coalesce(sum(qtd_lida_origem), 0) AS lidos,
    coalesce(sum(qtd_gravada_destino), 0) AS gravados,
    round(avg(duracao_seg), 2) AS duracao_media_seg,
    round(100.0 * count_if(status = 'FAILED') / nullif(count(*), 0), 2) AS taxa_falha_percentual
FROM mflix.control.control_ingestion_log;
