import pytest
from pyspark.sql import SparkSession

from cdq.config import AuditConfig
from cdq.synthetic import dados_sinteticos


@pytest.fixture(scope="session")
def spark():
    """Sessão Spark local compartilhada. Poucas partições de shuffle deixam os testes rápidos."""
    s = (
        SparkSession.builder.master("local[2]")
        .appName("cdq-testes")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def config():
    return AuditConfig.from_dict(
        {
            "inicio": "2026-01-01",
            "fim_exclusivo": "2026-02-01",
            "fluxos": {
                "fatura": ["fatura_menu", "fatura_selecao", "fatura_pdf"],
                "pagamento": ["pix_oferta", "pix_confirmacao"],
            },
            "apis": ["listar_faturas", "gerar_pix", "confirmar_pagamento"],
            "extras_obrigatorios": ["sessionid", "lastfeature", "statename"],
        }
    )


@pytest.fixture(scope="session")
def dados(spark):
    return dados_sinteticos(spark)


def linhas(df, *colunas):
    """Conjunto de tuplas de um DataFrame, para comparar sem depender da ordem."""
    cols = colunas or df.columns
    def h(v):
        return tuple(v) if isinstance(v, list) else v

    return {tuple(h(r[c]) for c in cols) for r in df.select(*cols).collect()}
