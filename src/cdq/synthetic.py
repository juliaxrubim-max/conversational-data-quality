"""Dados sintéticos: um conjunto pequeno e determinístico para os testes e um gerador
de volume para os experimentos de performance."""
from __future__ import annotations

import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cdq import schemas


def dados_sinteticos(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """Fixture de 13 eventos, cada um desenhado para exercitar uma regra.

    Esperado pela construção: duas categorias ausentes (fatura_pdf, que só tem registro
    antes do período, e pix_confirmacao), uma categoria multiestado (fatura_menu), uma
    API ausente (confirmar_pagamento), uma ação malformada (E12), um JSON não
    interpretado (E06) e duas transações dentro do escopo.
    """

    def extras(state: str, feature: str = "fatura", **kw: str) -> str:
        return json.dumps({"StateName": state, "LastFeature": feature, "SessionId": "S001", **kw})

    linhas = [
        ("E01", "2026-01-03", "fatura_menu", "exibir", extras("menu_a")),
        ("E02", "2026-01-04", "fatura_menu", "exibir", extras("menu_a")),  # mesmo estado: não é duplicidade
        ("E03", "2026-01-05", "fatura_menu", "exibir", extras("menu_b")),  # segundo estado: sinalizado
        # chave com espaços e capitalização diferente: exige normalização
        ("E04", "2026-01-06", "fatura_selecao", "selecionar",
         json.dumps({"StateName": "selecao", " lastFeature ": " fatura ", "SessionId": "S002"})),
        ("E05", "2026-01-07", "pix_oferta", "exibir", extras("oferta", "pix")),
        ("E06", "2026-01-08", "pix_oferta", "exibir", "{invalid"),  # JSON que não pode ser interpretado
        ("E07", "2026-01-09", "pix_oferta", "exibir", json.dumps({"StateName": "oferta"})),  # atributos faltando
        ("E08", "2026-01-10", "integracao_status", "listar_faturas|B01|ok", extras("menu_a")),
        ("E09", "2026-01-11", "integracao_status", "listar_faturas|B02|ok", extras("menu_b")),  # 2 blocos
        ("E10", "2026-01-12", "integracao_status", "gerar_pix|B03|ok", extras("oferta")),
        ("E11", "2026-01-13", "integracao_status", "api_desconhecida|B04|erro", extras("oferta")),  # fora do catálogo
        ("E12", "2026-01-14", "integracao_status", "gerar_pix", extras("oferta")),  # sem bloco
        ("E13", "2025-12-31", "fatura_pdf", "exibir", extras("pdf")),  # antes do período
    ]
    eventos = spark.createDataFrame(linhas, "event_id string, dia string, categoria string, acao string, extras string")
    eventos = eventos.withColumn("dia", F.to_date("dia"))
    transacoes = spark.createDataFrame(
        [("T01", "fatura_menu"), ("T02", "pix_oferta"), ("T03", "fora_escopo")], schemas.TRANSACOES
    )
    return eventos, transacoes


def gerar_volume(spark: SparkSession, n_eventos: int, n_categorias: int = 40, semente: int = 7) -> DataFrame:
    """Gera ``n_eventos`` eventos sintéticos para experimentos de performance.

    Cerca de 5% dos JSON são inválidos e 10% não têm o atributo ``SessionId``.
    A distribuição das categorias é uniforme: não reproduz skew de dados reais.
    """
    base = spark.range(n_eventos).withColumnRenamed("id", "n")
    r = lambda salt: F.rand(semente + salt)  # noqa: E731
    cat = F.concat(F.lit("cat_"), F.floor(r(1) * n_categorias).cast("int").cast("string"))
    estado = F.concat(F.lit("estado_"), F.floor(r(2) * 3).cast("int").cast("string"))
    com_sessao = F.when(r(3) < 0.10, F.lit(None)).otherwise(F.concat(F.lit("S"), F.floor(r(4) * 100000).cast("string")))
    extras_ok = F.to_json(F.struct(estado.alias("StateName"), F.lit("fatura").alias("LastFeature"), com_sessao.alias("SessionId")))
    extras = F.when(r(5) < 0.05, F.lit("{invalid")).otherwise(extras_ok)
    return base.select(
        F.concat(F.lit("E"), F.col("n").cast("string")).alias("event_id"),
        F.date_add(F.lit("2026-01-01").cast("date"), F.floor(r(6) * 31).cast("int")).alias("dia"),
        cat.alias("categoria"),
        F.lit("exibir").alias("acao"),
        extras.alias("extras"),
    )
