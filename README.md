# Ingestão Moderna de Dados — `sample_mflix` → Bronze

> Trabalho Final · Engenharia de Dados · Unifor
> **Grupo:** `<preencher>` · **Turma:** `<preencher>`

Pipeline de ingestão que extrai as coleções do `sample_mflix` (MongoDB) e as
materializa numa camada Bronze em Delta, com rastreabilidade por registro,
controle de execuções e carga incremental idempotente.

---

## Sumário

- [Arquitetura](#arquitetura)
- [Decisões técnicas](#decisões-técnicas)
- [Como executar](#como-executar)
- [Evidências de execução](#evidências-de-execução)
- [Limitações conhecidas](#limitações-conhecidas)

---

## Arquitetura

> **TODO (P4):** diagrama + descrição. Versão completa em [docs/ARQUITETURA.md](docs/ARQUITETURA.md).

Fluxo em dois estágios:

```
MongoDB sample_mflix  →  Landing (JSONL no Volume)  →  Bronze (Delta)  →  Silver
                                    ↑ Autoloader
                         control_ingestion_log registra cada etapa
```

---

## Decisões técnicas

> Cada linha abaixo precisa virar um parágrafo com a **justificativa** — é isso
> que a rubrica avalia, não a decisão em si.

| Tema | Decisão | Justificativa |
|---|---|---|
| Arquitetura | Dois estágios (landing + Autoloader) | *TODO* |
| Formato da landing | *TODO* | *TODO* |
| Schema drift (R7) | *TODO* | *TODO* |
| Idempotência (R3) | *TODO* | *TODO* |
| Persistência da watermark | *TODO* | *TODO* |
| Particionamento da Bronze | *TODO* | *TODO* |
| Nomenclatura catálogo/schema/tabela | *TODO* | *TODO* |

### Boas práticas de uso de recursos (R2)

> Mínimo de **quatro** técnicas, cada uma com justificativa. *TODO (P1)*

### Exceções à fidelidade da Bronze (R6)

> Campos excluídos da projection e por quê. *TODO (P1/P2)*

### Limiares de reconciliação (R8)

> Qual divergência dispara `PARTIAL` e qual dispara `FAILED`. *TODO (P3)*

---

## Como executar

> *TODO:* pré-requisitos, criação do secret scope, ordem dos jobs, parâmetros.

**Credenciais:** a URI do MongoDB vive em um Databricks Secret Scope, criado por
um notebook separado do projeto. Nenhuma credencial é versionada.

Verificação antes de cada push. O comando procura o *formato* de uma connection
string com senha embutida (`usuario:senha@host`), olhando só as linhas que o
grupo adicionou — buscar pela palavra "password" devolve dezenas de falsos
positivos vindos da própria documentação e do histórico herdado do professor:

```bash
git log -p upstream/main..HEAD | grep "^+" | grep -nE "://[^/ ]*:[^@ ]*@"
```

---

## Evidências de execução

| # | Execução | Evidência |
|---|---|---|
| 1 | Carga full inicial | *TODO* |
| 2 | Incremental sem novidades | *TODO* |
| 3 | Incremental com dados novos | *TODO* |

Arquivos em [docs/evidencias/](docs/evidencias/).

---

## Limitações conhecidas

> *TODO.* Seção valorizada: reconhecer limite é maturidade de engenharia.
> Candidatos: watermark lexicográfica de `movies.lastupdated`, documentos sem o
> campo de watermark, `plot_embedding` descartado, restrições do Free Edition.

---

## Organização do trabalho

Divisão de tarefas, decisões fechadas e regras de git em
[docs/TAREFAS.md](docs/TAREFAS.md). Contribuições individuais em
[CONTRIBUICOES.md](CONTRIBUICOES.md).
