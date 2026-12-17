"""Etapa 5: duplicidade de instrumentação (cardinalidade categoria x estado)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def estados_por_evento(preenchidos: DataFrame, chave_estado: str = "statename") -> DataFrame:
    """(categoria, estado) para cada evento que informa o estado do chatbot."""
    return preenchidos.filter(F.col("chave_normalizada") == chave_estado.lower()).select(
        "categoria", F.col("valor").alias("estado")
    )


def categorias_multiestado(estados: DataFrame) -> DataFrame:
    """Categorias associadas a mais de um estado distinto.

    Várias linhas da mesma categoria não indicam duplicidade: usuários diferentes podem
    repetir a mesma interação. O sinal é a **cardinalidade** da relação categoria -> estado.
    Se uma categoria aparece em estados diferentes, o tracking pode estar mal instrumentado.

    ``countDistinct`` conta os estados e ``collect_set`` guarda a evidência. ``sort_array``
    deixa a evidência determinística (``collect_set`` não garante ordem).

    A regra sinaliza para **revisão**. Não prova duplicidade física do evento nem defeito
    funcional: uma mesma categoria pode ser usada de forma legítima em mais de um estado.
    """
    return (
        estados.groupBy("categoria")
        .agg(
            F.countDistinct("estado").alias("qtd_estados"),
            F.sort_array(F.collect_set("estado")).alias("estados"),
        )
        .filter(F.col("qtd_estados") > 1)
    )


def detalhe_estados(estados: DataFrame, multiestado: DataFrame) -> DataFrame:
    """Estados de cada categoria sinalizada. ``left_semi`` recupera o detalhe sem trazer colunas extras."""
    return estados.join(multiestado.select("categoria"), "categoria", "left_semi").distinct()
