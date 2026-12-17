# control_ingestion_log — histórico completo

```sql
SELECT start_time, collection, load_type, watermark_inicial, watermark_final,
       qtd_lida_origem, qtd_gravada_destino, qtd_total_origem, qtd_total_destino,
       duracao_seg, status, mensagem_erro
FROM <catalog>.bronze.control_ingestion_log
ORDER BY start_time, collection;
```

| start_time | collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | qtd_total_origem | qtd_total_destino | duracao_seg | status | mensagem_erro |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-17T02:26:40.200+00:00 | movies | full | null | 2015-09-17 17:31:50.663000000 | 23539 | 23539 | 23539 | 23539 | 57.533 | SUCCESS | null |
| 2026-12-17T02:26:51.636+00:00 | comments | full | null | 2026-12-15T05:37:06+00:00 | 50326 | 50326 | 50326 | 50326 | 61.112 | SUCCESS | null |
| 2026-12-17T02:26:56.864+00:00 | users | full | null | null | 185 | 185 | 185 | 185 | 69.269 | SUCCESS | null |
| 2026-12-17T02:26:58.188+00:00 | theaters | full | null | null | 1564 | 1564 | 1564 | 1564 | 81.357 | SUCCESS | null |
| 2026-12-17T02:26:59.701+00:00 | sessions | full | null | null | 1 | 1 | 1 | 1 | 94.376 | SUCCESS | null |
| 2026-12-17T02:27:00.883+00:00 | embedded_movies | full | null | null | 1500 | 1500 | 1500 | 1500 | 106.707 | SUCCESS | null |
| 2026-12-17T03:01:13.212+00:00 | movies | incremental | 2015-09-17 17:31:50.663000000 | 2015-09-17 17:31:50.663000000 | 0 | 0 | 23539 | 23539 | 1310.34 | SUCCESS | sem registros novos na origem |
| 2026-12-17T03:01:15.542+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | null | 50326 | null | 888.733 | FAILED | [bronze] RuntimeError: Failed to reconnect streaming listener to the new Spark client |
| 2026-12-17T03:01:16.479+00:00 | users | full | null | null | 185 | 0 | 185 | 185 | 1332.407 | SUCCESS | null |
| 2026-12-17T03:01:17.807+00:00 | theaters | full | null | null | 1564 | 0 | 1564 | 1564 | 1345.884 | SUCCESS | null |
| 2026-12-17T03:01:19.076+00:00 | sessions | full | null | null | 1 | 0 | 1 | 1 | 1359.152 | SUCCESS | null |
| 2026-12-17T03:01:20.129+00:00 | embedded_movies | full | null | null | 1500 | 0 | 1500 | 1500 | 1374.148 | SUCCESS | null |
| 2026-12-17T03:15:46.469+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | null | 50326 | null | 19.721 | FAILED | [bronze] RuntimeError: Failed to reconnect streaming listener to the new Spark client |
| 2026-12-17T03:19:02.810+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | 0 | 50326 | 50326 | 246.674 | SUCCESS | sem registros novos na origem |
| 2026-12-17T03:22:53.787+00:00 | movies | incremental | 2015-09-17 17:31:50.663000000 | 2015-09-17 17:31:50.663000000 | 0 | 0 | 23539 | 23539 | 12.651 | SUCCESS | sem registros novos na origem |
| 2026-12-17T03:22:55.232+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | 0 | 50326 | 50326 | 16.492 | SUCCESS | sem registros novos na origem |
| 2026-12-17T03:22:56.153+00:00 | users | full | null | null | 185 | 0 | 185 | 185 | 36.403 | SUCCESS | null |
| 2026-12-17T03:22:57.441+00:00 | theaters | full | null | null | 1564 | 0 | 1564 | 1564 | 49.539 | SUCCESS | null |
| 2026-12-17T03:22:58.773+00:00 | sessions | full | null | null | 1 | 0 | 1 | 1 | 63.014 | SUCCESS | null |
| 2026-12-17T03:22:59.801+00:00 | embedded_movies | full | null | null | 1500 | 0 | 1500 | 1500 | 78.17 | SUCCESS | null |
| 2026-12-17T03:24:57.102+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | 0 | 50326 | 50326 | 52.137 | SUCCESS | sem registros novos na origem |
| 2026-12-17T03:25:46.313+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | 0 | 50326 | 50326 | 5.284 | SUCCESS | sem registros novos na origem |
| 2026-12-17T03:30:36.526+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-17T03:29:16.744000+00:00 | 6 | 6 | 50332 | 50332 | 16.368 | SUCCESS | null |

`duracao_seg` mede do início da extração até o registro do controle pela etapa Bronze. Nas
execuções de 03:01 a etapa Bronze só consolidou esses manifestos na execução seguinte (após a falha
do listener), por isso a duração aparece maior.
