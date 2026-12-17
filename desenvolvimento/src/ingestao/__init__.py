"""Pipeline genérico de ingestão do MongoDB para Delta Bronze."""

from .configuracao import (
    ConfiguracaoColecao,
    ConfiguracaoPipeline,
    ErroConfiguracao,
    carregar_configuracoes,
)
from .extracao import (
    DocumentoExtraido,
    DocumentoInvalido,
    ExtratorMongo,
    LoteExtracao,
    construir_filtro,
    serializar_documento,
)
from .carga_bronze import (
    CarregadorBronze,
    ErroCargaBronze,
    ResultadoCargaBronze,
)
from .controle import ControleIngestao
from .pipeline import ResultadoColecao, executar_ingestao
from .quarentena import GravadorQuarentena

__all__ = [
    "ConfiguracaoColecao",
    "ConfiguracaoPipeline",
    "CarregadorBronze",
    "ControleIngestao",
    "ErroConfiguracao",
    "ErroCargaBronze",
    "GravadorQuarentena",
    "DocumentoExtraido",
    "DocumentoInvalido",
    "ExtratorMongo",
    "LoteExtracao",
    "ResultadoCargaBronze",
    "ResultadoColecao",
    "carregar_configuracoes",
    "construir_filtro",
    "executar_ingestao",
    "serializar_documento",
]
