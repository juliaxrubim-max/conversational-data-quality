"""A versão modular precisa produzir o mesmo resultado do código monolítico original
(exemplos/auditoria_monolitica.py). É a prova de que a refatoração preservou o comportamento."""
import pytest

import auditoria_monolitica as mono
from cdq import auditar
from cdq.config import AuditConfig
from tests.conftest import linhas

COMPARAR = [
    "cobertura", "ausentes", "inventario", "lastfeature", "duplicidades", "detalhe",
    "resultado_api", "dimensao", "api_ausente", "api_malformada", "json_invalido", "completude", "alertas",
]


@pytest.mark.parametrize("nome", COMPARAR)
def test_mesma_saida_que_o_monolito(spark, nome):
    eventos, transacoes = mono.dados_sinteticos(spark)
    esperado = mono.auditar(spark, eventos, transacoes, mono.CONFIG)[nome]
    obtido = auditar(spark, eventos, transacoes, AuditConfig.from_dict(mono.CONFIG)).como_dict()[nome]
    assert sorted(obtido.columns) == sorted(esperado.columns)
    cols = sorted(esperado.columns)
    # arrays viram texto para a comparação
    def norm(df):
        return {tuple(str(v) for v in t) for t in linhas(df, *cols)}
    assert norm(obtido) == norm(esperado)
