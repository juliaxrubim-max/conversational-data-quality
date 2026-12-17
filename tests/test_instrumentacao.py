from cdq import instrumentation as i
from tests.conftest import linhas


def _pre(spark, rows):
    return spark.createDataFrame(rows, "categoria string, chave_normalizada string, valor string, event_id string")


def test_repetir_o_mesmo_estado_nao_e_duplicidade(spark):
    pre = _pre(spark, [("c", "statename", "a", "1"), ("c", "statename", "a", "2"), ("c", "statename", "a", "3")])
    assert i.categorias_multiestado(i.estados_por_evento(pre)).count() == 0


def test_dois_estados_sinalizam_e_a_evidencia_e_ordenada(spark):
    pre = _pre(spark, [("c", "statename", "z", "1"), ("c", "statename", "a", "2"), ("c", "statename", "a", "3"), ("d", "statename", "x", "4")])
    multi = i.categorias_multiestado(i.estados_por_evento(pre))
    assert [tuple(r) for r in multi.collect()] == [("c", 2, ["a", "z"])]


def test_ignora_outras_chaves(spark):
    pre = _pre(spark, [("c", "lastfeature", "a", "1"), ("c", "lastfeature", "b", "2")])
    assert i.estados_por_evento(pre).count() == 0


def test_detalhe_retorna_so_categorias_sinalizadas(spark):
    pre = _pre(spark, [("c", "statename", "a", "1"), ("c", "statename", "b", "2"), ("d", "statename", "x", "3")])
    est = i.estados_por_evento(pre)
    det = i.detalhe_estados(est, i.categorias_multiestado(est))
    assert linhas(det) == {("c", "a"), ("c", "b")}
