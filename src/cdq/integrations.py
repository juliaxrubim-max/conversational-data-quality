"""Etapa 6: auditoria dos registros de integrações com sistemas externos.

Os eventos de integração guardam vários atributos concatenados na coluna ``acao``,
separados por um delimitador (``api|bloco|status``). A auditoria é feita sobre esses
**registros**: não há chamada às APIs nem análise de sucesso ou de HTTP.
"""
from __future__ import annotations

import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdq.config import AuditConfig


def extrai_acoes(periodo: DataFrame, config: AuditConfig) -> DataFrame:
    """Extrai nome da integração e identificador do bloco da coluna ``acao``.

    Parte da base do **período**, e não da base de trackings: a categoria de integração
    não pertence ao catálogo de trackings e seria descartada pelo filtro.

    ``split`` recebe uma expressão regular, então o delimitador é escapado.
    ``try_element_at`` (índices a partir de 1) devolve nulo quando o campo não existe, em
    vez de falhar: uma ação malformada vira uma linha sinalizável, e não um erro do job.
    """
    delimitador = re.escape(config.delimitador_acao)
    return (
        periodo.filter(F.col("categoria") == config.categoria_integracao)
        .withColumn("partes", F.split("acao", delimitador))
        .withColumn("api", F.trim(F.expr("try_element_at(partes, 1)")))
        .withColumn("bloco", F.trim(F.expr("try_element_at(partes, 2)")))
        .withColumn("estado", F.get_json_object("extras", "$.StateName"))
    )


def blocos_por_api(acoes: DataFrame, catalogo_apis: DataFrame) -> DataFrame:
    """Blocos distintos e não vazios por integração esperada.

    Mais de um bloco para a mesma integração é um sinal para investigação. Não é
    necessariamente defeito: a mesma API pode ser chamada de blocos diferentes.
    """
    validas = acoes.join(catalogo_apis, "api", "left_semi")
    return (
        validas.filter(F.col("bloco").isNotNull() & (F.col("bloco") != ""))
        .groupBy("api")
        .agg(
            F.countDistinct("bloco").alias("qtd_blocos"),
            F.sort_array(F.collect_set("bloco")).alias("blocos"),
        )
    )


def resultado_api(acoes: DataFrame, catalogo_apis: DataFrame, blocos: DataFrame) -> DataFrame:
    """Cada registro de integração com as marcas ``api_esperada`` e ``multiplos_blocos``."""
    esperadas = catalogo_apis.withColumn("api_esperada", F.lit(True))
    return (
        acoes.join(esperadas, "api", "left")
        .join(blocos, "api", "left")
        .fillna({"api_esperada": False, "qtd_blocos": 0})
        .withColumn("multiplos_blocos", F.col("qtd_blocos") > 1)
    )


def apis_ausentes(acoes: DataFrame, catalogo_apis: DataFrame) -> DataFrame:
    """Integrações esperadas sem nenhum registro (``left_anti``)."""
    return catalogo_apis.join(acoes.select("api").distinct(), "api", "left_anti")


def acoes_malformadas(acoes: DataFrame) -> DataFrame:
    """Ações sem nome de integração ou sem identificador de bloco."""
    return acoes.filter(
        F.col("api").isNull() | (F.col("api") == "") | F.col("bloco").isNull() | (F.col("bloco") == "")
    )
