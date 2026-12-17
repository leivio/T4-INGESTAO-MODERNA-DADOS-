# Execução 1 — Carga full inicial

Consulta sobre `<catalog>.bronze.control_ingestion_log` (run de 2026-12-17 02:26 UTC). As 6 coleções
foram processadas; `qtd_lida_origem = qtd_gravada_destino = qtd_total_origem = qtd_total_destino`.

| start_time | collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | qtd_total_origem | qtd_total_destino | duracao_seg | status |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-17T02:26:40.200+00:00 | movies | full | null | 2015-09-17 17:31:50.663000000 | 23539 | 23539 | 23539 | 23539 | 57.533 | SUCCESS |
| 2026-12-17T02:26:51.636+00:00 | comments | full | null | 2026-12-15T05:37:06+00:00 | 50326 | 50326 | 50326 | 50326 | 61.112 | SUCCESS |
| 2026-12-17T02:26:56.864+00:00 | users | full | null | null | 185 | 185 | 185 | 185 | 69.269 | SUCCESS |
| 2026-12-17T02:26:58.188+00:00 | theaters | full | null | null | 1564 | 1564 | 1564 | 1564 | 81.357 | SUCCESS |
| 2026-12-17T02:26:59.701+00:00 | sessions | full | null | null | 1 | 1 | 1 | 1 | 94.376 | SUCCESS |
| 2026-12-17T02:27:00.883+00:00 | embedded_movies | full | null | null | 1500 | 1500 | 1500 | 1500 | 106.707 | SUCCESS |

Notas:
- `movies` e `comments` são configuradas como **incrementais**. Na 1ª execução não existe watermark,
  então rodam como carga inicial (`load_type = full`) e já gravam a `watermark_final`.
- Os volumes diferem levemente dos aproximados no enunciado porque o banco `sample_mflix` usado
  é compartilhado pela turma. Por exemplo, `comments` já tinha documentos de teste inseridos por outros
  grupos (maior `date` = 2026-12-15).
