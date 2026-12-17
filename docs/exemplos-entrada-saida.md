# Exemplos de entrada e saída

Saídas **reais** de `cd src && python -m cdq`, Spark 3.5.3, sobre os dados sintéticos de `src/cdq/synthetic.py`.

## Entrada (resumo)

13 eventos (`E01`–`E13`) e 2 transações. Casos plantados de propósito:

| Caso | Evento | Esperado |
|---|---|---|
| Categoria sem evento no período | `fatura_pdf` (só `E13`, fora do período), `pix_confirmacao` | `evento_ausente` |
| Categoria com 2 estados | `fatura_menu` → `menu_a`, `menu_b` | `categoria_multiestado` |
| Chave com grafia diferente | `E04`: ` lastFeature ` | inventário com 2 variantes |
| JSON malformado | `E06` | `extras_nao_interpretado` |
| Atributos faltando | `E07` (só `StateName`) | `atributo_ausente` |
| API sem registro | `confirmar_pagamento` | `api_ausente` |
| API em 2 blocos | `listar_faturas` (`B01`, `B02`) | `api_multibloco` |
| API fora do catálogo | `E11` | `api_nao_catalogada` |
| Ação sem bloco | `E12` | `acao_malformada` |

## cobertura

```
                                                                                
+--------------+-------+----------+----------+
|categoria     |eventos|primeiro  |ultimo    |
+--------------+-------+----------+----------+
|pix_oferta    |3      |2026-01-07|2026-01-09|
|fatura_menu   |3      |2026-01-03|2026-01-05|
|fatura_selecao|1      |2026-01-06|2026-01-06|
+--------------+-------+----------+----------+
```

## ausentes

```
+---------------+---------+
|categoria      |fluxo    |
+---------------+---------+
|pix_confirmacao|pagamento|
|fatura_pdf     |fatura   |
+---------------+---------+
```

## variantes_chave

```
+-----------------+----------------------------+-----------+-------------+
|chave_normalizada|variantes                   |ocorrencias|qtd_variantes|
+-----------------+----------------------------+-----------+-------------+
|statename        |[StateName]                 |6          |1            |
|sessionid        |[SessionId]                 |5          |1            |
|lastfeature      |[ lastFeature , LastFeature]|5          |2            |
+-----------------+----------------------------+-----------+-------------+
```

## duplicidades

```
+-----------+-----------+----------------+
|categoria  |qtd_estados|estados         |
+-----------+-----------+----------------+
|fatura_menu|2          |[menu_a, menu_b]|
+-----------+-----------+----------------+
```

## api_ausente

```
+-------------------+
|api                |
+-------------------+
|confirmar_pagamento|
+-------------------+
```

## json_invalido

```
+--------+----------+
|event_id|categoria |
+--------+----------+
|E06     |pix_oferta|
+--------+----------+
```

## completude

```
+--------------+-----------------+-----+---------+--------------+
|categoria     |chave_normalizada|total|faltantes|pct_completude|
+--------------+-----------------+-----+---------+--------------+
|pix_oferta    |sessionid        |3    |2        |33.33         |
|fatura_menu   |sessionid        |3    |0        |100.0         |
|fatura_selecao|sessionid        |1    |0        |100.0         |
|fatura_menu   |lastfeature      |3    |0        |100.0         |
|fatura_selecao|lastfeature      |1    |0        |100.0         |
|pix_oferta    |statename        |3    |1        |66.67         |
|fatura_menu   |statename        |3    |0        |100.0         |
|pix_oferta    |lastfeature      |3    |2        |33.33         |
|fatura_selecao|statename        |1    |0        |100.0         |
+--------------+-----------------+-----+---------+--------------+
```

## alertas

```
                                                                                
+-----------------------+-------------------+-------------------+
|regra                  |entidade           |evidencia          |
+-----------------------+-------------------+-------------------+
|evento_ausente         |pix_confirmacao    |pagamento          |
|evento_ausente         |fatura_pdf         |fatura             |
|categoria_multiestado  |fatura_menu        |["menu_a","menu_b"]|
|api_ausente            |confirmar_pagamento|sem registro       |
|api_multibloco         |listar_faturas     |["B01","B02"]      |
|api_nao_catalogada     |E11                |api_desconhecida   |
|acao_malformada        |E12                |gerar_pix          |
|extras_nao_interpretado|E06                |pix_oferta         |
|atributo_ausente       |E06                |sessionid          |
|atributo_ausente       |E07                |sessionid          |
|atributo_ausente       |E06                |lastfeature        |
|atributo_ausente       |E07                |lastfeature        |
|atributo_ausente       |E06                |statename          |
+-----------------------+-------------------+-------------------+
```

Colunas longas (`extras`, `acao`) foram omitidas nos blocos de integração por largura; veja a execução completa rodando o comando acima.
