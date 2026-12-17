"""Documenta, com casos reais, o comportamento de from_json com MapType(string, string)."""
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

from cdq import semistructured as s
from tests.conftest import linhas


def _base(spark, rows):
    df = spark.createDataFrame([(str(i), "c", j) for i, j in enumerate(rows)], "event_id string, categoria string, extras string")
    return df.withColumn("extras_map", F.from_json("extras", MapType(StringType(), StringType())))


def test_chaves_desconhecidas_entram_no_inventario(spark):
    b = _base(spark, ['{"a":"1","novo":"2"}'])
    assert linhas(s.inventario_chaves(s.explode_atributos(b))) == {("a",), ("novo",)}


def test_normaliza_chave_mas_preserva_o_valor(spark):
    b = _base(spark, ['{" LastFeature ":" Fatura "}'])
    r = s.explode_atributos(b).collect()[0]
    assert r["chave_normalizada"] == "lastfeature"
    assert r["valor"] == "Fatura"  # trim no valor, mas a capitalização continua


def test_valores_nulos_e_vazios_sao_descartados(spark):
    b = _base(spark, ['{"k":"x"}', '{"k":""}', '{"k":"  "}', '{"k":null}'])
    pre = s.valores_preenchidos(s.explode_atributos(b))
    assert linhas(pre, "valor") == {("x",)}


def test_valores_distintos_de_uma_propriedade(spark):
    b = _base(spark, ['{"LastFeature":"a"}', '{" lastfeature ":"a"}', '{"LASTFEATURE":"b"}'])
    pre = s.valores_preenchidos(s.explode_atributos(b))
    assert linhas(s.valores_da_chave(pre, "LastFeature")) == {("a",), ("b",)}


def test_variantes_de_chave(spark):
    b = _base(spark, ['{"StateName":"x"}', '{" statename ":"y"}'])
    v = s.variantes_de_chave(s.explode_atributos(b)).collect()[0]
    assert v["qtd_variantes"] == 2 and v["ocorrencias"] == 2


def test_json_invalido_vira_mapa_nulo(spark):
    # texto que não é objeto, vazio ou nulo: mapa nulo
    b = _base(spark, ["{invalid", "[1,2]", "", None, '{"ok":"1"}'])
    assert linhas(s.json_invalido(b), "event_id") == {("0",), ("1",), ("2",), ("3",)}


def test_objeto_vazio_nao_e_json_invalido(spark):
    # limitação documentada: "{}" é um mapa vazio, não nulo. A completude é que o captura.
    b = _base(spark, ["{}"])
    assert s.json_invalido(b).count() == 0
    assert s.explode_atributos(b).count() == 0


def test_objeto_aninhado_e_numeros_viram_texto(spark):
    # MapType(string, string) não é um parser de JSON aninhado: guarda o trecho como texto
    b = _base(spark, ['{"a":{"b":1},"n":1,"t":true}'])
    valores = {r["chave"]: r["valor"] for r in s.explode_atributos(b).collect()}
    assert valores == {"a": '{"b":1}', "n": "1", "t": "true"}
