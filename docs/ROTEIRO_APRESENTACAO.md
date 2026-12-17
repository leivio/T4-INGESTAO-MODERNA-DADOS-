# Apresentação técnica — 15 minutos

| Tempo | Tópico | Demonstração |
| --- | --- | --- |
| 2 min | Problema e arquitetura | Mostrar o diagrama e explicar Atlas, Landing, Bronze, controle e quarentena. |
| 3 min | Configuração e processamento | Abrir YAML, JSON e extrator. Mostrar as seis coleções, o cursor em lotes, a escrita linha a linha, o pool e o retry. |
| 3 min | Incremental e idempotência | Mostrar a fronteira de `date` e o `MERGE` por ID e hash. Explicar a chave técnica e a preservação de versões. |
| 3 min | Qualidade e schema drift | Mostrar JSON canônico, limiares do lote, reconciliação e a quarentena observada no teste isolado. |
| 3 min | Evidências | Comparar carga inicial, incremental vazia e incremental com dados. Mostrar as métricas do teste isolado e a watermark preservada na falha. |
| 1 min | Limitações | Explicar timestamps empatados, registros atrasados e a diferença entre uma observação acumulada e uma prova por lote. |

## Pontos para defender

- O avanço da watermark vem apenas do histórico de execuções bem-sucedidas.
- Cada tentativa de extração usa seu próprio arquivo. Um arquivo parcialmente escrito fica fora do `MERGE`.
- Comparar só os totais pode esconder IDs distintos. O diagnóstico acumulado informa diferenças nas duas direções.
- A quarentena guarda a referência ao JSONL protegido; as evidências apresentam apenas contagens e motivos.
