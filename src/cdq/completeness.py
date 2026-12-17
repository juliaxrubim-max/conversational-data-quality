"""Etapa 8: completude dos atributos obrigatórios por categoria.

Há duas implementações com o mesmo resultado e custos diferentes:

* ``faltantes_grade`` / ``completude_grade``: monta a grade evento x atributo esperado
  (``crossJoin``) e usa ``left_anti`` com os pares efetivamente preenchidos. É a mais
  fácil de explicar e permite listar **cada par faltante**, mas cria
  ``eventos x atributos`` linhas.
* ``completude_flags``: uma única passada, com uma coluna booleana por atributo
  (``exists`` sobre as entradas do mapa) e agregação condicional. Não faz crossJoin nem
  explode, mas devolve só os totais, não o detalhe por evento.

Regras comuns: um atributo conta como preenchido se a chave existe (comparada já
normalizada) e o valor não é nulo nem vazio; JSON inválido conta como ausência de todos
os atributos.
"""
from __future__ import annotations

from typing import Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from cdq.semistructured import normaliza_chave


def _obrigatorios(spark: SparkSession, chaves: Sequence[str]) -> DataFrame:
    return spark.createDataFrame([(k.lower(),) for k in chaves], "chave_normalizada string")


def faltantes_grade(base: DataFrame, preenchidos: DataFrame, chaves: Sequence[str]) -> DataFrame:
    """Pares (evento, atributo obrigatório) que não aparecem preenchidos."""
    obrigatorios = _obrigatorios(base.sparkSession, chaves)
    grade = base.select("event_id", "categoria").crossJoin(obrigatorios)
    presentes = preenchidos.select("event_id", "chave_normalizada").distinct()
    return grade.join(presentes, ["event_id", "chave_normalizada"], "left_anti")


def completude_grade(base: DataFrame, faltantes: DataFrame, chaves: Sequence[str]) -> DataFrame:
    """% de completude por (categoria, atributo), a partir da grade."""
    obrigatorios = _obrigatorios(base.sparkSession, chaves)
    totais = (
        base.select("event_id", "categoria")
        .crossJoin(obrigatorios)
        .groupBy("categoria", "chave_normalizada")
        .agg(F.count("*").alias("total"))
    )
    contagem = faltantes.groupBy("categoria", "chave_normalizada").agg(F.count("*").alias("faltantes"))
    return _finaliza(totais.join(contagem, ["categoria", "chave_normalizada"], "left"))


def completude_flags(base: DataFrame, chaves: Sequence[str]) -> DataFrame:
    """Mesma métrica em uma passada, sem ``crossJoin`` nem ``explode``."""
    partes = []
    for chave in dict.fromkeys(k.lower() for k in chaves):
        preenchido = F.coalesce(F.exists(F.map_entries("extras_map"), _entrada_preenchida(chave)), F.lit(False))
        partes.append(
            base.groupBy("categoria")
            .agg(
                F.count("*").alias("total"),
                F.sum(F.when(preenchido, 0).otherwise(1)).alias("faltantes"),
            )
            .withColumn("chave_normalizada", F.lit(chave))
        )
    # uma agregação por atributo; unionByName junta as colunas pelo nome
    resultado = partes[0]
    for parte in partes[1:]:
        resultado = resultado.unionByName(parte)
    return _finaliza(resultado.select("categoria", "chave_normalizada", "total", "faltantes"))


def _entrada_preenchida(chave: str):
    """Predicado (função de 1 argumento, como o PySpark exige) para uma entrada do mapa."""

    def predicado(entrada: Column) -> Column:
        valor = entrada["value"]
        return (normaliza_chave(entrada["key"]) == chave) & valor.isNotNull() & (F.trim(valor) != "")

    return predicado


def _finaliza(df: DataFrame) -> DataFrame:
    return (
        df.fillna({"faltantes": 0})
        .withColumn("faltantes", F.col("faltantes").cast("long"))
        .withColumn("pct_completude", F.round(100 * (1 - F.col("faltantes") / F.col("total")), 2))
    )
