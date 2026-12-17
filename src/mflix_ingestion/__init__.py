"""Pipeline genérica de ingestão MongoDB (sample_mflix) -> Landing -> Bronze (Delta).

Módulos:
    config     - carga/validação da configuração externalizada (R1)
    utils      - retry com backoff, serialização BSON -> JSON, helpers de tempo
    watermark  - watermark composta (campo, _id) e montagem de filtros (R3)
    extractor  - EXTRACT: leitura paginada do MongoDB com pool e retomada (R2)
    landing    - escrita em lotes na landing com publicação atômica + manifestos
    bronze     - LOAD: Auto Loader -> Bronze Delta com MERGE insert-only (R3/R6/R7)
    control    - CONTROL: tabela control_ingestion_log e watermark persistida (R5)
    quality    - reconciliação e regras de qualidade (R8)
    pipeline   - orquestração das etapas

Os módulos config/utils/watermark/quality não importam pyspark, para que
possam ser testados localmente com pytest.
"""

__version__ = "1.0.0"
