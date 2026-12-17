"""Executa a auditoria sobre os dados sintéticos: ``python -m cdq`` (a partir de ``src``)."""
from pyspark.sql import SparkSession

from cdq.config import AuditConfig
from cdq.pipeline import auditar
from cdq.synthetic import dados_sinteticos

CONFIG = AuditConfig.from_dict(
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


def main() -> None:
    spark = SparkSession.builder.master("local[2]").appName("cdq").config("spark.sql.shuffle.partitions", "4").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        eventos, transacoes = dados_sinteticos(spark)
        for nome, df in auditar(spark, eventos, transacoes, CONFIG).como_dict().items():
            print(f"\n== {nome}")
            df.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
