# Execução 2 — Carga incremental sem novidades

`03_executar_pipeline` com `collection = comments`, logo após a carga inicial.

| start_time | collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | qtd_total_origem | qtd_total_destino | duracao_seg | status | mensagem_erro |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-17T03:19:02.810+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | 0 | 50326 | 50326 | 246.674 | SUCCESS | sem registros novos na origem |

- `qtd_lida_origem = 0` e `status = SUCCESS`. A watermark permanece a mesma.
- O mesmo resultado se repetiu nas execuções de 03:22:55, 03:24:57 e 03:25:46 (ver log completo).

## Prova de idempotência (reexecução de todas as coleções às 03:22)

| start_time | collection | load_type | qtd_lida_origem | qtd_gravada_destino | qtd_total_origem | qtd_total_destino | status |
|---|---|---|---|---|---|---|---|
| 2026-12-17T03:22:53.787+00:00 | movies | incremental | 0 | 0 | 23539 | 23539 | SUCCESS |
| 2026-12-17T03:22:55.232+00:00 | comments | incremental | 0 | 0 | 50326 | 50326 | SUCCESS |
| 2026-12-17T03:22:56.153+00:00 | users | full | 185 | 0 | 185 | 185 | SUCCESS |
| 2026-12-17T03:22:57.441+00:00 | theaters | full | 1564 | 0 | 1564 | 1564 | SUCCESS |
| 2026-12-17T03:22:58.773+00:00 | sessions | full | 1 | 0 | 1 | 1 | SUCCESS |
| 2026-12-17T03:22:59.801+00:00 | embedded_movies | full | 1500 | 0 | 1500 | 1500 | SUCCESS |

As coleções *full* releem todos os documentos, mas **nenhuma linha é gravada de novo**
(`qtd_gravada_destino = 0`) graças ao MERGE insert-only por `(_source_id, _record_hash)`.
Os totais da Bronze continuam iguais aos da origem.

## Tratamento de falha (registrado, sem avançar a watermark)

| start_time | collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | status | mensagem_erro |
|---|---|---|---|---|---|---|---|
| 2026-12-17T03:01:15.542+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | FAILED | [bronze] RuntimeError: Failed to reconnect streaming listener to the new Spark client |
| 2026-12-17T03:15:46.469+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-15T05:37:06+00:00 | 0 | FAILED | [bronze] RuntimeError: Failed to reconnect streaming listener to the new Spark client |

Falha de infraestrutura do Serverless ao reiniciar o Python numa sessão com streams anteriores
(corrigida no commit "Corrige falha do listener de streaming no Serverless em reexecuções").
As execuções `FAILED` são ignoradas na leitura da watermark.
