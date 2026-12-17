"""Parâmetros da auditoria, separados da lógica de processamento.

A mesma estrutura de processamento é reutilizada em jornadas diferentes: só os
parâmetros mudam (período, categorias por fluxo, integrações esperadas e atributos
obrigatórios). A validação acontece antes de qualquer consulta, para que um erro de
configuração falhe cedo e com mensagem clara, e não no meio de um job Spark.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, Mapping


class ConfigError(ValueError):
    """Configuração inválida."""


def _data(valor: Any, campo: str) -> date:
    if isinstance(valor, date):
        return valor
    try:
        return date.fromisoformat(str(valor))
    except ValueError as exc:
        raise ConfigError(f"{campo}: data inválida {valor!r} (use AAAA-MM-DD)") from exc


def _lista_limpa(itens: Any, campo: str) -> tuple[str, ...]:
    """Remove espaços e vazios e mantém a ordem, sem repetições."""
    if isinstance(itens, str) or not isinstance(itens, (list, tuple)):
        raise ConfigError(f"{campo}: esperava uma lista, recebeu {type(itens).__name__}")
    vistos: dict[str, None] = {}
    for item in itens:
        limpo = str(item).strip()
        if limpo:
            vistos.setdefault(limpo, None)
    return tuple(vistos)


@dataclass(frozen=True)
class AuditConfig:
    """Parâmetros de uma execução.

    O período é fechado à esquerda e aberto à direita: ``inicio <= dia < fim_exclusivo``.
    Assim, períodos consecutivos não se sobrepõem nem deixam lacunas.
    """

    inicio: date
    fim_exclusivo: date
    fluxos: Mapping[str, tuple[str, ...]]
    apis: tuple[str, ...]
    extras_obrigatorios: tuple[str, ...]
    categoria_integracao: str = "integracao_status"
    delimitador_acao: str = "|"
    chave_estado: str = "statename"
    chave_feature: str = "lastfeature"

    def __post_init__(self) -> None:
        if self.fim_exclusivo <= self.inicio:
            raise ConfigError("fim_exclusivo deve ser posterior a inicio")
        if not self.fluxos or not any(self.fluxos.values()):
            raise ConfigError("fluxos: informe ao menos uma categoria")
        if not self.apis:
            raise ConfigError("apis: informe ao menos uma integração esperada")
        if not self.extras_obrigatorios:
            raise ConfigError("extras_obrigatorios: informe ao menos um atributo")
        if len(self.delimitador_acao) != 1:
            raise ConfigError("delimitador_acao deve ter um caractere")

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "AuditConfig":
        """Cria a configuração a partir de um dicionário (por exemplo, lido de um JSON)."""
        faltando = {"inicio", "fim_exclusivo", "fluxos", "apis", "extras_obrigatorios"} - set(d)
        if faltando:
            raise ConfigError(f"parâmetros ausentes: {sorted(faltando)}")
        fluxos = {nome: _lista_limpa(cats, f"fluxos.{nome}") for nome, cats in d["fluxos"].items()}
        # chaves obrigatórias são comparadas já normalizadas (minúsculas, sem espaços)
        extras = tuple(k.lower() for k in _lista_limpa(d["extras_obrigatorios"], "extras_obrigatorios"))
        extras = tuple(dict.fromkeys(extras))
        opcionais = {k: d[k] for k in ("categoria_integracao", "delimitador_acao", "chave_estado", "chave_feature") if k in d}
        return cls(
            inicio=_data(d["inicio"], "inicio"),
            fim_exclusivo=_data(d["fim_exclusivo"], "fim_exclusivo"),
            fluxos=fluxos,
            apis=_lista_limpa(d["apis"], "apis"),
            extras_obrigatorios=extras,
            **opcionais,
        )

    @property
    def categorias(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(c for cats in self.fluxos.values() for c in cats))
