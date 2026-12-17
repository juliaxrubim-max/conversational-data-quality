"""Orquestração: encadeia as etapas e devolve todos os resultados."""
from __future__ import annotations

from dataclasses import dataclass, fields

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cdq import base as b
from cdq import completeness, coverage, dimension, instrumentation, integrations, report, semistructured
from cdq.config import AuditConfig


@dataclass(frozen=True)
class ResultadoAuditoria:
    """Resultados por etapa (DataFrames, ainda não materializados) e o relatório consolidado."""

    cobertura: DataFrame
    ausentes: DataFrame
    inventario: DataFrame
    variantes_chave: DataFrame
    lastfeature: DataFrame
    duplicidades: DataFrame
    detalhe: DataFrame
    resultado_api: DataFrame
    dimensao: DataFrame
    api_ausente: DataFrame
    api_malformada: DataFrame
    json_invalido: DataFrame
    completude: DataFrame
    alertas: DataFrame

    def como_dict(self) -> dict[str, DataFrame]:
        return {f.name: getattr(self, f.name) for f in fields(self)}


def auditar(spark: SparkSession, eventos: DataFrame, transacoes: DataFrame, config: AuditConfig) -> ResultadoAuditoria:
    """Executa todas as validações para os parâmetros informados.

    Nada é materializado aqui: o Spark só calcula quando uma ação (``show``, ``count``,
    ``collect``, escrita) é chamada. Isso permite escolher o que executar e inspecionar o
    plano (``explain``) antes.
    """
    catalogo = b.monta_catalogo(spark, config)
    catalogo_apis = b.monta_catalogo_apis(spark, config)
    periodo = b.filtra_periodo(eventos, config)
    base = b.monta_base(periodo, catalogo)

    cob = coverage.cobertura(base)
    ausentes = coverage.categorias_ausentes(catalogo, cob)

    atributos = semistructured.explode_atributos(base)
    preenchidos = semistructured.valores_preenchidos(atributos)
    invalidos = semistructured.json_invalido(base)

    estados = instrumentation.estados_por_evento(preenchidos, config.chave_estado)
    multiestado = instrumentation.categorias_multiestado(estados)

    acoes = integrations.extrai_acoes(periodo, config)
    blocos = integrations.blocos_por_api(acoes, catalogo_apis)
    res_api = integrations.resultado_api(acoes, catalogo_apis, blocos)
    api_aus = integrations.apis_ausentes(acoes, catalogo_apis)
    malformadas = integrations.acoes_malformadas(acoes)

    faltantes = completeness.faltantes_grade(base, preenchidos, config.extras_obrigatorios)

    alertas = report.consolida(
        [
            report.alerta(ausentes, "evento_ausente", "categoria", F.col("fluxo")),
            report.alerta(multiestado, "categoria_multiestado", "categoria", F.to_json("estados")),
            report.alerta(api_aus, "api_ausente", "api", F.lit("sem registro")),
            report.alerta(blocos.filter("qtd_blocos > 1"), "api_multibloco", "api", F.to_json("blocos")),
            report.alerta(res_api.filter(~F.col("api_esperada")), "api_nao_catalogada", "event_id", F.col("api")),
            report.alerta(malformadas, "acao_malformada", "event_id", F.col("acao")),
            report.alerta(invalidos, "extras_nao_interpretado", "event_id", F.col("categoria")),
            report.alerta(faltantes, "atributo_ausente", "event_id", F.col("chave_normalizada")),
        ]
    )

    return ResultadoAuditoria(
        cobertura=cob,
        ausentes=ausentes,
        inventario=semistructured.inventario_chaves(atributos),
        variantes_chave=semistructured.variantes_de_chave(atributos),
        lastfeature=semistructured.valores_da_chave(preenchidos, config.chave_feature),
        duplicidades=multiestado,
        detalhe=instrumentation.detalhe_estados(estados, multiestado),
        resultado_api=res_api,
        dimensao=dimension.dimensao_monitorada(transacoes, catalogo),
        api_ausente=api_aus,
        api_malformada=malformadas,
        json_invalido=invalidos,
        completude=completeness.completude_grade(base, faltantes, config.extras_obrigatorios),
        alertas=alertas,
    )
