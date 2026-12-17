"""Etapa 2: cobertura dos eventos esperados."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def cobertura(base: DataFrame) -> DataFrame:
    """Para cada categoria observada: quantidade de eventos e primeiro e último dia."""
    return base.groupBy("categoria").agg(
        F.count("*").alias("eventos"),
        F.min("dia").alias("primeiro"),
        F.max("dia").alias("ultimo"),
    )


def categorias_ausentes(catalogo: DataFrame, cobertura_df: DataFrame) -> DataFrame:
    """Categorias do catálogo sem nenhum registro no período.

    ``left_anti`` devolve as linhas do catálogo (lado esquerdo) que **não** têm
    correspondente na cobertura. Um ``inner join`` faria o oposto, e um ``left join``
    seguido de ``filter(isNull)`` daria o mesmo resultado com mais código.

    A ausência de registros não prova falha: a etapa pode simplesmente não ter tido
    tráfego no período. A regra serve para direcionar a investigação.
    """
    return catalogo.join(cobertura_df, "categoria", "left_anti")
