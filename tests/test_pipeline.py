"""Teste de ponta a ponta com o conjunto sintético (resultados esperados pela construção)."""
from cdq import auditar
from tests.conftest import linhas


def test_resultados_esperados(spark, dados, config):
    eventos, transacoes = dados
    r = auditar(spark, eventos, transacoes, config)

    assert linhas(r.ausentes, "categoria") == {("fatura_pdf",), ("pix_confirmacao",)}   # fatura_pdf só tem E13, fora do período
    assert linhas(r.duplicidades, "categoria") == {("fatura_menu",)}
    assert linhas(r.api_ausente, "api") == {("confirmar_pagamento",)}
    assert linhas(r.api_malformada, "event_id") == {("E12",)}
    assert linhas(r.json_invalido, "event_id") == {("E06",)}
    assert r.dimensao.count() == 2
    assert linhas(r.lastfeature, "valor") == {("fatura",), ("pix",)}  # E04: chave com espaços e valor com espaços


def test_cobertura(spark, dados, config):
    r = auditar(spark, *dados, config)
    assert linhas(r.cobertura, "categoria", "eventos") == {("fatura_menu", 3), ("fatura_selecao", 1), ("pix_oferta", 3)}


def test_relatorio_consolidado(spark, dados, config):
    r = auditar(spark, *dados, config)
    assert r.alertas.columns == ["regra", "entidade", "evidencia"]
    por_regra = {x["regra"]: x["n"] for x in r.alertas.groupBy("regra").count().withColumnRenamed("count", "n").collect()}
    assert por_regra == {
        "evento_ausente": 2,
        "categoria_multiestado": 1,
        "api_ausente": 1,
        "api_multibloco": 1,
        "api_nao_catalogada": 1,
        "acao_malformada": 1,
        "extras_nao_interpretado": 1,
        "atributo_ausente": 5,  # uma entidade pode ter vários alertas
    }


def test_resultado_sem_eventos(spark, config):
    from cdq import schemas

    vazio = spark.createDataFrame([], schemas.EVENTOS)
    trans = spark.createDataFrame([], schemas.TRANSACOES)
    r = auditar(spark, vazio, trans, config)
    assert r.ausentes.count() == 5 and r.api_ausente.count() == 3 and r.cobertura.count() == 0
