"""Leitura e validação das configurações externalizadas da pipeline."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

COLECOES_OBRIGATORIAS = {
    "movies",
    "comments",
    "users",
    "theaters",
    "sessions",
    "embedded_movies",
}
MODOS_CARGA = {"full", "incremental"}


class ErroConfiguracao(ValueError):
    """Indica configuração ausente, inválida ou inconsistente."""


@dataclass(frozen=True)
class ConfiguracaoProjeto:
    nome: str
    sistema_origem: str
    banco_dados: str


@dataclass(frozen=True)
class ConfiguracaoDatabricks:
    catalogo: str
    esquema_bronze: str
    esquema_quarentena: str
    caminho_volume_landing: str
    caminho_base_bronze: str
    caminho_base_checkpoint: str


@dataclass(frozen=True)
class ConfiguracaoSegredos:
    escopo: str
    chave_uri_mongodb: str


@dataclass(frozen=True)
class ConfiguracaoIngestao:
    tamanho_lote_padrao: int
    tentativas: int
    atraso_inicial_segundos: float
    tolerancia_reconciliacao_percentual: float
    caminho_origem: str


@dataclass(frozen=True)
class ConfiguracaoControle:
    tabela: str
    tabela_quarentena: str


@dataclass(frozen=True)
class ConfiguracaoColecao:
    colecao: str
    modo_carga: str
    campo_watermark: str | None
    destino: str
    tamanho_lote: int
    particoes_saida: int
    projecao: dict[str, int] | None
    habilitada: bool


@dataclass(frozen=True)
class ConfiguracaoPipeline:
    projeto: ConfiguracaoProjeto
    databricks: ConfiguracaoDatabricks
    segredos: ConfiguracaoSegredos
    ingestao: ConfiguracaoIngestao
    controle: ConfiguracaoControle
    colecoes: tuple[ConfiguracaoColecao, ...]

    @property
    def colecoes_habilitadas(self) -> tuple[ConfiguracaoColecao, ...]:
        """Retorna somente coleções marcadas para execução."""

        return tuple(item for item in self.colecoes if item.habilitada)

    def obter_colecao(self, nome: str) -> ConfiguracaoColecao:
        """Localiza uma coleção configurada pelo nome."""

        for configuracao in self.colecoes:
            if configuracao.colecao == nome:
                return configuracao
        raise ErroConfiguracao(f"Coleção não configurada: {nome}")


def carregar_configuracoes(diretorio: str | Path) -> ConfiguracaoPipeline:
    """Carrega e valida os arquivos YAML e JSON do diretório informado."""

    diretorio = Path(diretorio)
    dados_pipeline = _ler_yaml(diretorio / "pipeline_config.yaml")
    dados_colecoes = _ler_json(diretorio / "collections.json")

    projeto = _secao(dados_pipeline, "projeto")
    databricks = _secao(dados_pipeline, "databricks")
    segredos = _secao(dados_pipeline, "segredos")
    ingestao = _secao(dados_pipeline, "ingestao")
    controle = _secao(dados_pipeline, "controle")

    configuracao = ConfiguracaoPipeline(
        projeto=ConfiguracaoProjeto(
            nome=_texto(projeto, "nome"),
            sistema_origem=_texto(projeto, "sistema_origem"),
            banco_dados=_texto(projeto, "banco_dados"),
        ),
        databricks=ConfiguracaoDatabricks(
            catalogo=_texto(databricks, "catalogo"),
            esquema_bronze=_texto(databricks, "esquema_bronze"),
            esquema_quarentena=_texto(databricks, "esquema_quarentena"),
            caminho_volume_landing=_texto(databricks, "caminho_volume_landing"),
            caminho_base_bronze=_texto(databricks, "caminho_base_bronze"),
            caminho_base_checkpoint=_texto(databricks, "caminho_base_checkpoint"),
        ),
        segredos=ConfiguracaoSegredos(
            escopo=_texto(segredos, "escopo"),
            chave_uri_mongodb=_texto(segredos, "chave_uri_mongodb"),
        ),
        ingestao=ConfiguracaoIngestao(
            tamanho_lote_padrao=_inteiro_positivo(ingestao, "tamanho_lote_padrao"),
            tentativas=_inteiro_positivo(ingestao, "tentativas"),
            atraso_inicial_segundos=_numero_nao_negativo(
                ingestao, "atraso_inicial_segundos"
            ),
            tolerancia_reconciliacao_percentual=_percentual(
                ingestao, "tolerancia_reconciliacao_percentual"
            ),
            caminho_origem=_texto(ingestao, "caminho_origem"),
        ),
        controle=ConfiguracaoControle(
            tabela=_texto(controle, "tabela"),
            tabela_quarentena=_texto(controle, "tabela_quarentena"),
        ),
        colecoes=_carregar_colecoes(dados_colecoes),
    )

    _validar_colecoes_obrigatorias(configuracao.colecoes)
    return configuracao


def _ler_yaml(caminho: Path) -> Mapping[str, Any]:
    if not caminho.is_file():
        raise ErroConfiguracao(f"Arquivo não encontrado: {caminho}")
    with caminho.open(encoding="utf-8") as arquivo:
        dados = yaml.safe_load(arquivo)
    return _mapeamento(dados, str(caminho))


def _ler_json(caminho: Path) -> Mapping[str, Any]:
    if not caminho.is_file():
        raise ErroConfiguracao(f"Arquivo não encontrado: {caminho}")
    with caminho.open(encoding="utf-8") as arquivo:
        dados = json.load(arquivo)
    return _mapeamento(dados, str(caminho))


def _carregar_colecoes(dados: Mapping[str, Any]) -> tuple[ConfiguracaoColecao, ...]:
    itens = dados.get("colecoes")
    if not isinstance(itens, list) or not itens:
        raise ErroConfiguracao("'colecoes' deve ser uma lista não vazia")

    colecoes: list[ConfiguracaoColecao] = []
    nomes: set[str] = set()
    for indice, item_bruto in enumerate(itens):
        item = _mapeamento(item_bruto, f"colecoes[{indice}]")
        nome = _texto(item, "colecao")
        if nome in nomes:
            raise ErroConfiguracao(f"Coleção duplicada: {nome}")
        nomes.add(nome)

        modo_carga = _texto(item, "modo_carga")
        if modo_carga not in MODOS_CARGA:
            raise ErroConfiguracao(
                f"Modo de carga inválido para {nome}: {modo_carga}"
            )

        campo_watermark = item.get("campo_watermark")
        if campo_watermark is not None and not isinstance(campo_watermark, str):
            raise ErroConfiguracao(f"Watermark inválida para {nome}")
        if modo_carga == "incremental" and not campo_watermark:
            raise ErroConfiguracao(
                f"Coleção incremental sem campo_watermark: {nome}"
            )

        projecao = item.get("projecao")
        if projecao is not None and not isinstance(projecao, dict):
            raise ErroConfiguracao(f"Projeção inválida para {nome}")
        if projecao and projecao.get("_id") in (0, False):
            raise ErroConfiguracao(f"A projeção não pode remover _id de {nome}")
        if projecao is not None:
            raise ErroConfiguracao(
                f"A Bronze preserva o documento completo; remova 'projecao' de {nome}"
            )

        habilitada = item.get("habilitada")
        if not isinstance(habilitada, bool):
            raise ErroConfiguracao(f"'habilitada' deve ser booleana para {nome}")

        colecoes.append(
            ConfiguracaoColecao(
                colecao=nome,
                modo_carga=modo_carga,
                campo_watermark=campo_watermark,
                destino=_texto(item, "destino"),
                tamanho_lote=_inteiro_positivo(item, "tamanho_lote"),
                particoes_saida=_inteiro_positivo(item, "particoes_saida"),
                projecao=projecao,
                habilitada=habilitada,
            )
        )
    return tuple(colecoes)


def _validar_colecoes_obrigatorias(
    colecoes: tuple[ConfiguracaoColecao, ...],
) -> None:
    nomes = {item.colecao for item in colecoes}
    ausentes = COLECOES_OBRIGATORIAS - nomes
    if ausentes:
        raise ErroConfiguracao(
            "Coleções obrigatórias ausentes: " + ", ".join(sorted(ausentes))
        )


def _secao(dados: Mapping[str, Any], chave: str) -> Mapping[str, Any]:
    return _mapeamento(dados.get(chave), f"seção '{chave}'")


def _mapeamento(valor: Any, contexto: str) -> Mapping[str, Any]:
    if not isinstance(valor, Mapping):
        raise ErroConfiguracao(f"{contexto} deve ser um objeto")
    return valor


def _texto(dados: Mapping[str, Any], chave: str) -> str:
    valor = dados.get(chave)
    if not isinstance(valor, str) or not valor.strip():
        raise ErroConfiguracao(f"'{chave}' deve ser um texto não vazio")
    return valor.strip()


def _inteiro_positivo(dados: Mapping[str, Any], chave: str) -> int:
    valor = dados.get(chave)
    if isinstance(valor, bool) or not isinstance(valor, int) or valor <= 0:
        raise ErroConfiguracao(f"'{chave}' deve ser um inteiro positivo")
    return valor


def _numero_nao_negativo(dados: Mapping[str, Any], chave: str) -> float:
    valor = dados.get(chave)
    if isinstance(valor, bool) or not isinstance(valor, (int, float)) or valor < 0:
        raise ErroConfiguracao(f"'{chave}' deve ser um número não negativo")
    return float(valor)


def _percentual(dados: Mapping[str, Any], chave: str) -> float:
    valor = _numero_nao_negativo(dados, chave)
    if valor > 100:
        raise ErroConfiguracao(f"'{chave}' deve estar entre 0 e 100")
    return valor
