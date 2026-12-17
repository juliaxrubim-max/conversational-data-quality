from datetime import date

from cdq import base, coverage
from tests.conftest import linhas
from cdq import schemas


def _eventos(spark, rows):
    return spark.createDataFrame(rows, schemas.EVENTOS)


def test_periodo_fechado_a_esquerda_e_aberto_a_direita(spark, config):
    ev = _eventos(spark, [
        ("A", date(2025, 12, 31), "c", "x", "{}"),
        ("B", date(2026, 1, 1), "c", "x", "{}"),    # inclui o início
        ("C", date(2026, 1, 31), "c", "x", "{}"),
        ("D", date(2026, 2, 1), "c", "x", "{}"),    # exclui o fim
    ])
    assert linhas(base.filtra_periodo(ev, config), "event_id") == {("B",), ("C",)}


def test_catalogo_com_categoria_repetida_nao_multiplica_eventos(spark, config):
    # a mesma categoria em dois fluxos: um inner join duplicaria os eventos
    catalogo = spark.createDataFrame([("f1", "c"), ("f2", "c")], schemas.CATALOGO)
    ev = _eventos(spark, [("A", date(2026, 1, 2), "c", "x", '{"k":"v"}')])
    assert base.monta_base(ev, catalogo).count() == 1
    assert ev.join(catalogo, "categoria", "inner").count() == 2  # o que o semi join evita


def test_base_descarta_categorias_fora_do_catalogo(spark, config):
    catalogo = base.monta_catalogo(spark, config)
    ev = _eventos(spark, [("A", date(2026, 1, 2), "fatura_menu", "x", "{}"), ("B", date(2026, 1, 2), "outra", "x", "{}")])
    assert linhas(base.monta_base(ev, catalogo), "event_id") == {("A",)}


def test_cobertura_conta_e_intervalo(spark, config):
    catalogo = base.monta_catalogo(spark, config)
    ev = _eventos(spark, [
        ("A", date(2026, 1, 3), "fatura_menu", "x", "{}"),
        ("B", date(2026, 1, 9), "fatura_menu", "x", "{}"),
    ])
    cob = coverage.cobertura(base.monta_base(ev, catalogo))
    assert linhas(cob) == {("fatura_menu", 2, date(2026, 1, 3), date(2026, 1, 9))}


def test_ausentes_usa_left_anti(spark, config):
    catalogo = base.monta_catalogo(spark, config)
    ev = _eventos(spark, [("A", date(2026, 1, 3), "fatura_menu", "x", "{}")])
    cob = coverage.cobertura(base.monta_base(ev, catalogo))
    ausentes = coverage.categorias_ausentes(catalogo, cob)
    assert linhas(ausentes, "categoria") == {("fatura_selecao",), ("fatura_pdf",), ("pix_oferta",), ("pix_confirmacao",)}
    assert ausentes.columns == ["categoria", "fluxo"]  # só colunas do catálogo: é a natureza do left_anti


def test_sem_eventos_todas_as_categorias_ficam_ausentes(spark, config):
    catalogo = base.monta_catalogo(spark, config)
    vazio = _eventos(spark, [])
    cob = coverage.cobertura(base.monta_base(vazio, catalogo))
    assert cob.count() == 0
    assert coverage.categorias_ausentes(catalogo, cob).count() == 5
