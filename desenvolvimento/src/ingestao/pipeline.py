"""Coordena a extração, gravação, quarentena e controle por coleção."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from pyspark.sql import SparkSession

from .carga_bronze import CarregadorBronze
from .configuracao import ConfiguracaoPipeline
from .controle import ControleIngestao
from .extracao import ExtratorMongo
from .landing import GravadorLanding
from .quarentena import GravadorQuarentena


@dataclass(frozen=True)
class ResultadoColecao:
    colecao: str
    status: str
    qtd_lida_origem: int
    qtd_gravada_destino: int
    qtd_ja_existente: int
    qtd_quarentena: int
    watermark_inicial: Any | None
    watermark_final: Any | None
    mensagem_erro: str | None


def executar_ingestao(
    spark: SparkSession,
    configuracao: ConfiguracaoPipeline,
    uri_mongodb: str,
    colecao_especifica: str | None = None,
    identificador_execucao: str | None = None,
) -> tuple[str, tuple[ResultadoColecao, ...]]:
    """Executa uma ou todas as coleções habilitadas com o mesmo fluxo."""

    identificador_execucao = identificador_execucao or str(uuid4())
    colecoes = configuracao.colecoes_habilitadas
    if colecao_especifica and colecao_especifica.lower() != "todas":
        colecoes = tuple(
            item for item in colecoes if item.colecao == colecao_especifica
        )
        if not colecoes:
            raise ValueError(
                f"Coleção inexistente ou desabilitada: {colecao_especifica}"
            )

    controle = ControleIngestao(spark, configuracao.controle)
    carregador = CarregadorBronze(
        spark=spark,
        configuracao=configuracao.databricks,
        identificador_execucao=identificador_execucao,
        caminho_origem=configuracao.ingestao.caminho_origem,
    )
    gravador_landing = GravadorLanding(
        configuracao.databricks.caminho_volume_landing
    )
    quarentena = GravadorQuarentena(
        spark=spark,
        configuracao=configuracao.databricks,
        tabela=configuracao.controle.tabela_quarentena,
    )
    resultados: list[ResultadoColecao] = []

    with ExtratorMongo(
        uri=uri_mongodb,
        banco_dados=configuracao.projeto.banco_dados,
        tentativas=configuracao.ingestao.tentativas,
        atraso_inicial_segundos=configuracao.ingestao.atraso_inicial_segundos,
    ) as extrator:
        extrator.verificar_conexao()
        for configuracao_colecao in colecoes:
            watermark_inicial = (
                controle.obter_watermark(configuracao_colecao.colecao)
                if configuracao_colecao.modo_carga == "incremental"
                else None
            )
            if (
                watermark_inicial is not None
                and not gravador_landing.tem_arquivos(
                    configuracao.projeto.banco_dados,
                    configuracao_colecao.colecao,
                )
            ):
                print(
                    f"[LANDING] Sem histórico de {configuracao_colecao.colecao}; "
                    "a execução fará a carga inicial completa para o Volume."
                )
                watermark_inicial = None
            inicio = controle.iniciar_execucao(
                identificador_execucao=identificador_execucao,
                colecao=configuracao_colecao.colecao,
                modo_carga=configuracao_colecao.modo_carga,
                watermark_inicial=watermark_inicial,
            )
            resultado = _executar_colecao(
                extrator=extrator,
                controle=controle,
                carregador=carregador,
                gravador_landing=gravador_landing,
                quarentena=quarentena,
                configuracao=configuracao,
                configuracao_colecao=configuracao_colecao,
                identificador_execucao=identificador_execucao,
                watermark_inicial=watermark_inicial,
                inicio=inicio,
            )
            resultados.append(resultado)

    return identificador_execucao, tuple(resultados)


def _executar_colecao(
    *,
    extrator: ExtratorMongo,
    controle: ControleIngestao,
    carregador: CarregadorBronze,
    gravador_landing: GravadorLanding,
    quarentena: GravadorQuarentena,
    configuracao: ConfiguracaoPipeline,
    configuracao_colecao: Any,
    identificador_execucao: str,
    watermark_inicial: Any | None,
    inicio: Any,
) -> ResultadoColecao:
    qtd_origem = 0
    qtd_observada = 0
    qtd_gravada = 0
    qtd_existente = 0
    qtd_quarentena = 0
    watermark_final = watermark_inicial
    numero_lote = 0
    status = "SUCCESS"
    mensagem_erro: str | None = None

    try:
        qtd_origem = extrator.contar_documentos(
            configuracao_colecao,
            watermark_inicial=watermark_inicial,
        )
        for lote in extrator.extrair_lotes(
            configuracao_colecao,
            watermark_inicial=watermark_inicial,
        ):
            qtd_observada += len(lote.documentos) + len(lote.invalidos)
            if lote.documentos:
                numero_lote += 1
                caminho_landing = gravador_landing.gravar_lote(
                    banco_dados=configuracao.projeto.banco_dados,
                    colecao=configuracao_colecao.colecao,
                    identificador_execucao=identificador_execucao,
                    numero_lote=numero_lote,
                    documentos=lote.documentos,
                )
                if caminho_landing:
                    print(
                        f"[LANDING] {len(lote.documentos)} documentos -> "
                        f"{caminho_landing}"
                    )
            resultado_carga = carregador.carregar_lote(
                configuracao_colecao,
                lote.documentos,
            )
            qtd_gravada += resultado_carga.qtd_gravada
            qtd_existente += resultado_carga.qtd_ja_existente
            qtd_quarentena += quarentena.gravar(
                identificador_execucao,
                configuracao_colecao.colecao,
                lote.invalidos,
            )

            for documento in lote.documentos:
                valor = documento.valor_watermark
                if valor is not None and (
                    watermark_final is None or valor > watermark_final
                ):
                    watermark_final = valor

        qtd_contabilizada = qtd_gravada + qtd_existente + qtd_quarentena
        if qtd_observada != qtd_origem or qtd_contabilizada != qtd_origem:
            status = "PARTIAL"
            mensagem_erro = (
                "Reconciliação divergente: "
                f"origem={qtd_origem}, observada={qtd_observada}, "
                f"gravada={qtd_gravada}, existente={qtd_existente}, "
                f"quarentena={qtd_quarentena}"
            )
        elif qtd_quarentena:
            status = "PARTIAL"
            mensagem_erro = f"{qtd_quarentena} documento(s) enviados à quarentena"
    except Exception as erro:
        status = "FAILED"
        mensagem_erro = f"{type(erro).__name__}: {erro}"

    controle.finalizar_execucao(
        identificador_execucao=identificador_execucao,
        colecao=configuracao_colecao.colecao,
        modo_carga=configuracao_colecao.modo_carga,
        watermark_inicial=watermark_inicial,
        watermark_final=watermark_final,
        qtd_lida_origem=qtd_origem,
        qtd_gravada_destino=qtd_gravada,
        qtd_ja_existente=qtd_existente,
        qtd_quarentena=qtd_quarentena,
        inicio=inicio,
        status=status,
        mensagem_erro=mensagem_erro,
    )

    return ResultadoColecao(
        colecao=configuracao_colecao.colecao,
        status=status,
        qtd_lida_origem=qtd_origem,
        qtd_gravada_destino=qtd_gravada,
        qtd_ja_existente=qtd_existente,
        qtd_quarentena=qtd_quarentena,
        watermark_inicial=watermark_inicial,
        watermark_final=watermark_final if status == "SUCCESS" else None,
        mensagem_erro=mensagem_erro,
    )
