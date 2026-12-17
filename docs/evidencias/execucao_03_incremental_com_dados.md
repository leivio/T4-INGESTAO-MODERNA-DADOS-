# Execução 3 — Carga incremental com dados novos

1. `04_inserir_dados_teste` inseriu 3 comentários (03:29:16 UTC).
2. `03_executar_pipeline` com `collection = comments` (03:30:36 UTC).

| start_time | collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | qtd_total_origem | qtd_total_destino | duracao_seg | status |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-17T03:30:36.526+00:00 | comments | incremental | 2026-12-15T05:37:06+00:00 | 2026-12-17T03:29:16.744000+00:00 | 6 | 6 | 50332 | 50332 | 16.368 | SUCCESS |

## Por que 6 documentos e não 3?

O MongoDB `sample_mflix` é **compartilhado pela turma**. Entre a Execução 2 e a 3, outro aluno
inseriu 3 comentários de teste (03:27:32). A carga incremental lê **todos** os documentos com chave
posterior à watermark, independentemente de quem os inseriu. Registros da Bronze com
`_ingestion_id = '9ef8a323-f064-4e2d-9750-b19c16c47748'`:

| name | email | text | date |
|---|---|---|---|
| Teste Cauã Mapurunga | teste@example.com | Teste incremental acadêmico 3 | 2026-12-17T03:27:32.652000+00:00 |
| Teste Cauã Mapurunga | teste@example.com | Teste incremental acadêmico 1 | 2026-12-17T03:27:32.652000+00:00 |
| Teste Cauã Mapurunga | teste@example.com | Teste incremental acadêmico 2 | 2026-12-17T03:27:32.652000+00:00 |
| Teste Ingestao | teste.ingestao@example.com | Comentário de teste 1 para validar a carga incremental | 2026-12-17T03:29:16.742000+00:00 |
| Teste Ingestao | teste.ingestao@example.com | Comentário de teste 2 para validar a carga incremental | 2026-12-17T03:29:16.743000+00:00 |
| Teste Ingestao | teste.ingestao@example.com | Comentário de teste 3 para validar a carga incremental | 2026-12-17T03:29:16.744000+00:00 |

## O que esta execução comprova
- **Só os novos registros foram lidos:** 6 de 50.332; nenhum registro anterior foi relido.
- **Sem duplicação:** `qtd_total_origem = qtd_total_destino = 50332` (= 50.326 + 6).
- **Watermark avançou** para o maior `date` lido (`2026-12-17T03:29:16.744`).
- **Empate de timestamp:** os 3 documentos do outro aluno têm o **mesmo `date`** (até o milissegundo).
  A watermark composta `(date, _id)` garante que nenhum documento com timestamp repetido seja
  perdido, o que uma watermark simples `date > x` não garante.

Consulta usada:
```sql
SELECT name, email, text, date
FROM <catalog>.bronze.mflix_comments
WHERE _ingestion_id = '9ef8a323-f064-4e2d-9750-b19c16c47748'
ORDER BY date;
```
