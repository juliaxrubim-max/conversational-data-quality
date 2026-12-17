from datetime import date

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

from cdq import completeness as c, semistructured as s
from tests.conftest import linhas

CHAVES = ["sessionid", "lastfeature", "statename"]


def _base(spark, jsons):
    rows = [(str(i), "cat_a" if i % 2 == 0 else "cat_b", date(2026, 1, 2), j) for i, j in enumerate(jsons)]
    df = spark.createDataFrame(rows, "event_id string, categoria string, dia date, extras string")
    return df.withColumn("extras_map", F.from_json("extras", MapType(StringType(), StringType())))


JSONS = [
    '{"SessionId":"S1","LastFeature":"f","StateName":"s"}',        # completo
    '{"SessionId":"","LastFeature":"f","StateName":"s"}',          # valor vazio: não conta
    '{" lastfeature ":"f","statename":"s","sessionid":"S"}',       # variantes de chave: conta
    "{invalid",                                                    # inválido: ausência de tudo
    "{}",                                                          # objeto vazio: ausência de tudo
    '{"SessionId":null,"LastFeature":"f","StateName":"s"}',        # nulo: não conta
]


def test_grade_e_flags_dao_o_mesmo_resultado(spark):
    b = _base(spark, JSONS)
    pre = s.valores_preenchidos(s.explode_atributos(b))
    falt = c.faltantes_grade(b, pre, CHAVES)
    grade = c.completude_grade(b, falt, CHAVES)
    flags = c.completude_flags(b, CHAVES)
    cols = ["categoria", "chave_normalizada", "total", "faltantes", "pct_completude"]
    assert linhas(grade, *cols) == linhas(flags, *cols)


def test_regras_de_preenchimento(spark):
    b = _base(spark, JSONS)
    pre = s.valores_preenchidos(s.explode_atributos(b))
    falt = c.faltantes_grade(b, pre, CHAVES)
    por_evento = {(r["event_id"], r["chave_normalizada"]) for r in falt.collect()}
    assert ("1", "sessionid") in por_evento            # valor vazio
    assert ("5", "sessionid") in por_evento            # valor nulo
    assert ("2", "lastfeature") not in por_evento      # variante de chave normalizada
    assert {k for e, k in por_evento if e == "3"} == set(CHAVES)  # JSON inválido
    assert {k for e, k in por_evento if e == "4"} == set(CHAVES)  # objeto vazio
    assert not any(e == "0" for e, _ in por_evento)


def test_percentual(spark):
    b = _base(spark, ['{"SessionId":"S"}', '{"SessionId":"S"}', "{}", "{}"])
    r = c.completude_flags(b, ["sessionid"])
    por_cat = {row["categoria"]: row["pct_completude"] for row in r.collect()}
    assert por_cat == {"cat_a": 50.0, "cat_b": 50.0}


def test_flags_funcionam_com_chaves_repetidas_no_json(spark):
    # "A" e "a" no mesmo JSON: transform_keys falharia; exists sobre as entradas não
    b = _base(spark, ['{"SessionId":"S","sessionid":"T","LastFeature":"f","StateName":"s"}'])
    r = c.completude_flags(b, CHAVES).collect()
    assert all(row["faltantes"] == 0 for row in r)
