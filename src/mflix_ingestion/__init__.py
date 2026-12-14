"""Pipeline de ingestão do sample_mflix (MongoDB) para a camada Bronze no Databricks.

Separação de responsabilidades (R1):
    config.py     -> leitura e validação da configuração externa (YAML + JSON)
    sources.py    -> EXTRACT: acesso à origem (MongoDB real ou dump em arquivo)
    extractor.py  -> EXTRACT: grava os documentos na landing (volume) em lotes
    bronze.py     -> LOAD:    Auto Loader da landing para tabelas Delta Bronze
    control.py    -> CONTROL: tabela control_ingestion_log e watermark
    quality.py    -> CONTROL: reconciliação e validações de qualidade (R8)
    utils.py      -> funções puras: watermark, serialização BSON, retry, nomes de arquivo
"""

__version__ = "1.0.0"
