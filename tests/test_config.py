from datetime import date

import pytest

from cdq.config import AuditConfig, ConfigError

BASE = {
    "inicio": "2026-01-01",
    "fim_exclusivo": "2026-02-01",
    "fluxos": {"f": ["a", " b ", "a", ""]},
    "apis": ["x", " x ", "", "y"],
    "extras_obrigatorios": ["SessionId", "sessionid", " LastFeature "],
}


def test_limpa_espacos_vazios_e_repeticoes():
    c = AuditConfig.from_dict(BASE)
    assert c.fluxos["f"] == ("a", "b")
    assert c.apis == ("x", "y")
    assert c.extras_obrigatorios == ("sessionid", "lastfeature")  # normalizados e sem repetição
    assert c.inicio == date(2026, 1, 1)
    assert c.categorias == ("a", "b")


@pytest.mark.parametrize(
    "mudanca, trecho",
    [
        ({"fim_exclusivo": "2026-01-01"}, "posterior"),
        ({"inicio": "01/01/2026"}, "inválida"),
        ({"fluxos": {}}, "ao menos uma categoria"),
        ({"apis": ["", " "]}, "integração"),
        ({"extras_obrigatorios": []}, "atributo"),
        ({"apis": "listar_faturas"}, "lista"),
        ({"delimitador_acao": "||"}, "um caractere"),
    ],
)
def test_configuracao_invalida_falha_cedo(mudanca, trecho):
    with pytest.raises(ConfigError, match=trecho):
        AuditConfig.from_dict({**BASE, **mudanca})


def test_parametro_ausente():
    d = dict(BASE)
    d.pop("apis")
    with pytest.raises(ConfigError, match="ausentes"):
        AuditConfig.from_dict(d)
