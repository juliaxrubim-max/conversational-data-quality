"""Etapa 3 e 4: atributos semiestruturados (campo ``extras``, em JSON)."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def normaliza_chave(coluna: str | Column) -> Column:
    """Chaves comparadas em minúsculas e sem espaços nas pontas.

    Só as **chaves** são normalizadas. Os valores mantêm a capitalização, porque em
    alguns campos (identificadores, por exemplo) a diferença entre maiúsculas e
    minúsculas pode ter significado.
    """
    return F.lower(F.trim(coluna))


def explode_atributos(base: DataFrame) -> DataFrame:
    """Uma linha por (evento, chave, valor).

    ``explode`` sobre um mapa gera uma linha por par chave/valor. Eventos com mapa nulo
    (JSON inválido) ou vazio desaparecem aqui, e por isso o JSON inválido é tratado em
    uma regra própria (``json_invalido``).
    """
    return (
        base.select("event_id", "categoria", F.explode("extras_map").alias("chave", "valor"))
        .withColumn("chave_normalizada", normaliza_chave("chave"))
        .withColumn("valor", F.trim("valor"))
    )


def valores_preenchidos(atributos: DataFrame) -> DataFrame:
    """Descarta valores nulos ou vazios (depois do ``trim``)."""
    return atributos.filter(F.col("valor").isNotNull() & (F.col("valor") != ""))


def inventario_chaves(atributos: DataFrame) -> DataFrame:
    """Todas as chaves distintas existentes nos eventos, com a grafia original.

    Não depende de uma lista de colunas conhecida: é o que torna o inventário dinâmico.
    """
    return atributos.select("chave").distinct()


def variantes_de_chave(atributos: DataFrame) -> DataFrame:
    """(Acréscimo da versão demonstrativa.) Chaves que só diferem por capitalização ou
    espaços, agrupadas pela chave normalizada. Mostra por que a normalização é necessária."""
    return (
        atributos.groupBy("chave_normalizada")
        .agg(F.sort_array(F.collect_set("chave")).alias("variantes"), F.count("*").alias("ocorrencias"))
        .withColumn("qtd_variantes", F.size("variantes"))
    )


def valores_da_chave(preenchidos: DataFrame, chave_normalizada: str) -> DataFrame:
    """Valores distintos de uma propriedade (por exemplo, ``lastfeature``)."""
    return preenchidos.filter(F.col("chave_normalizada") == chave_normalizada.lower()).select("valor").distinct()


def json_invalido(base: DataFrame) -> DataFrame:
    """Eventos cujo ``extras`` não pôde ser interpretado como objeto JSON.

    Comportamento observado no Spark 3.5.3 com ``MapType(string, string)`` (coberto em
    ``tests/test_semiestruturados.py``):

    * viram mapa **nulo** (e caem aqui): JSON malformado, JSON que não é objeto (ex.: lista),
      texto vazio e entrada nula;
    * **não** viram nulo: objeto aninhado (o trecho é mantido como texto), números e booleanos
      (convertidos para texto) e ``{}`` (mapa vazio, que o ``explode`` descarta). O ``{}`` não
      aparece aqui; ele é capturado pela completude, como ausência de todos os atributos.
    """
    return base.filter(F.col("extras_map").isNull()).select("event_id", "categoria")
