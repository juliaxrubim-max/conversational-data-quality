from datetime import date

from cdq import base, integrations as ig, schemas
from tests.conftest import linhas


def _acoes(spark, config, acoes):
    ev = spark.createDataFrame(
        [(str(i), date(2026, 1, 5), "integracao_status", a, '{"StateName":"s"}') for i, a in enumerate(acoes)], schemas.EVENTOS
    )
    return ig.extrai_acoes(base.filtra_periodo(ev, config), config)


def test_extrai_nome_e_bloco_com_espacos(spark, config):
    a = _acoes(spark, config, [" gerar_pix | B01 | ok"])
    r = a.collect()[0]
    assert (r["api"], r["bloco"]) == ("gerar_pix", "B01")


def test_acao_sem_bloco_nao_falha_e_e_sinalizada(spark, config):
    a = _acoes(spark, config, ["gerar_pix", "", "||", "gerar_pix|B01|ok"])
    # "gerar_pix" (sem bloco), "" (sem nome), "||" (vazio) são malformadas
    assert ig.acoes_malformadas(a).count() == 3


def test_blocos_distintos_por_api_esperada(spark, config):
    a = _acoes(spark, config, ["listar_faturas|B01|ok", "listar_faturas|B01|erro", "listar_faturas|B02|ok", "gerar_pix|B03|ok"])
    cat = base.monta_catalogo_apis(spark, config)
    blocos = ig.blocos_por_api(a, cat)
    assert linhas(blocos, "api", "qtd_blocos") == {("listar_faturas", 2), ("gerar_pix", 1)}


def test_api_fora_do_catalogo_e_marcada(spark, config):
    a = _acoes(spark, config, ["outra|B09|ok", "gerar_pix|B03|ok"])
    cat = base.monta_catalogo_apis(spark, config)
    res = ig.resultado_api(a, cat, ig.blocos_por_api(a, cat))
    assert linhas(res.filter("not api_esperada"), "api") == {("outra",)}


def test_api_esperada_sem_registro(spark, config):
    a = _acoes(spark, config, ["gerar_pix|B03|ok"])
    cat = base.monta_catalogo_apis(spark, config)
    assert linhas(ig.apis_ausentes(a, cat), "api") == {("listar_faturas",), ("confirmar_pagamento",)}


def test_so_a_categoria_de_integracao_e_considerada(spark, config):
    ev = spark.createDataFrame(
        [("1", date(2026, 1, 5), "fatura_menu", "gerar_pix|B01", "{}")], schemas.EVENTOS
    )
    assert ig.extrai_acoes(ev, config).count() == 0
