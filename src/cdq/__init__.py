"""Auditoria de qualidade de dados para jornadas conversacionais (versão demonstrativa).

Todos os dados são sintéticos. Veja o README para o que veio do projeto profissional
e o que foi acrescentado nesta versão.
"""
from cdq.config import AuditConfig
from cdq.pipeline import ResultadoAuditoria, auditar

__all__ = ["AuditConfig", "ResultadoAuditoria", "auditar"]
