"""Etapa 1: base parametrizada e catálogos.

Todas as validações seguintes partem do mesmo DataFrame de referência, construído a
partir dos parâmetros.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

from cdq import schemas
from cdq.config import AuditConfig


def monta_catalogo(spark: SparkSession, config: AuditConfig) -> DataFrame:
    """Catálogo (fluxo, categoria) esperado, a partir dos parâmetros."""
    linhas = [(fluxo, c) for fluxo, cats in config.fluxos.items() for c in cats]
    return spark.createDataFrame(linhas, schemas.CATALOGO)


def monta_catalogo_apis(spark: SparkSession, config: AuditConfig) -> DataFrame:
    """Integrações esperadas, sem espaços, vazios ou repetições."""
    return spark.createDataFrame([(a,) for a in config.apis], schemas.CATALOGO_APIS)


def filtra_periodo(eventos: DataFrame, config: AuditConfig) -> DataFrame:
    """Aplica o período ``inicio <= dia < fim_exclusivo``.

    Filtrar cedo reduz o volume de tudo o que vem depois e permite ao Spark empurrar o
    filtro para a leitura (partition pruning), quando a tabela de origem é particionada
    por data.
    """
    return eventos.filter(
        (F.col("dia") >= F.lit(config.inicio.isoformat()).cast("date"))
        & (F.col("dia") < F.lit(config.fim_exclusivo.isoformat()).cast("date"))
    )


def monta_base(periodo: DataFrame, catalogo: DataFrame) -> DataFrame:
    """Eventos do período cujas categorias pertencem ao catálogo, com o JSON interpretado.

    ``left_semi`` filtra sem trazer colunas do catálogo e sem multiplicar linhas: se o
    catálogo tivesse a mesma categoria em dois fluxos, um ``inner join`` duplicaria os
    eventos. O ``distinct`` no catálogo garante isso mesmo com linhas repetidas.

    O campo ``extras`` é interpretado como ``Map<string,string>``: aceita qualquer
    conjunto de chaves, sem schema fixo. Se o texto não puder ser interpretado, o mapa
    fica nulo e o evento é tratado como inválido nas etapas seguintes.
    """
    categorias = catalogo.select("categoria").distinct()
    return periodo.join(categorias, "categoria", "left_semi").withColumn(
        "extras_map", F.from_json("extras", MapType(StringType(), StringType()))
    )
