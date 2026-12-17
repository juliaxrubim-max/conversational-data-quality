"""Etapa 9: relatório único de inconsistências."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def alerta(df: DataFrame, regra: str, entidade: str, evidencia: Column) -> DataFrame:
    """Reduz qualquer resultado ao formato comum (regra, entidade, evidencia)."""
    return df.select(
        F.lit(regra).alias("regra"),
        F.col(entidade).cast("string").alias("entidade"),
        evidencia.cast("string").alias("evidencia"),
    )


def consolida(alertas: list[DataFrame]) -> DataFrame:
    """Une os alertas pelo **nome** das colunas.

    ``unionByName`` é mais seguro que ``union``, que casa colunas por posição e aceita
    em silêncio uma troca de ordem. Uma mesma entidade pode ter vários alertas: não some
    alertas como se fossem eventos únicos.
    """
    resultado = alertas[0]
    for df in alertas[1:]:
        resultado = resultado.unionByName(df)
    return resultado
