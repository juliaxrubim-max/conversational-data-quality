"""Schemas explícitos das entradas.

Inferir schema é conveniente em um notebook, mas em uma rotina reutilizável o schema
explícito evita surpresas (um tipo inferido de forma diferente entre execuções) e
documenta o contrato dos dados.
"""

# Eventos de tracking. ``extras`` é um JSON em texto; ``acao`` pode ter campos
# delimitados nos eventos de integração.
EVENTOS = "event_id string, dia date, categoria string, acao string, extras string"

# Dimensão de transações.
TRANSACOES = "transacao_id string, categoria string"

# Catálogo de trackings esperados por fluxo.
CATALOGO = "fluxo string, categoria string"

# Catálogo de integrações esperadas.
CATALOGO_APIS = "api string"

# Saída consolidada: uma linha por regra violada e entidade.
ALERTAS = "regra string, entidade string, evidencia string"
