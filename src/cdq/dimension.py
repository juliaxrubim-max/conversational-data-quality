"""Etapa 7: dimensão de transações das categorias monitoradas."""
from __future__ import annotations

from pyspark.sql import DataFrame


def dimensao_monitorada(transacoes: DataFrame, catalogo: DataFrame) -> DataFrame:
    """Transações cujas categorias pertencem ao catálogo.

    É só um filtro (``left_semi``). Não concilia eventos e transações por chave de
    negócio, não mede conversão e não valida pagamento.
    """
    return transacoes.join(catalogo.select("categoria").distinct(), "categoria", "left_semi")
