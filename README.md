# conversational-data-quality

Auditoria de qualidade de dados para **eventos de jornadas de chatbot**, em **PySpark**: cobertura, instrumentação, integrações, atributos semiestruturados e completude, com configuração por parâmetros, dados sintéticos e testes automatizados.

![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Tests](https://img.shields.io/badge/testes-54%20passando-2EA44F)
![Git](https://img.shields.io/badge/Git-F05032?logo=git&logoColor=white)
![IA](https://img.shields.io/badge/IA-uso%20declarado-6E56CF)

> **Dados 100% fictícios.** Nenhum dado, nome de cliente, plataforma ou consulta real está neste repositório.

## O problema

Em uma jornada de chatbot, cada interação gera um evento com categoria, data, ação e um campo `extras` em **JSON textual**. Antes de analisar qualquer coisa, é preciso responder: *os eventos esperados estão chegando? Cada categoria aponta para um único estado? As integrações registram o que deveriam? Os atributos obrigatórios vêm preenchidos?* Este repositório organiza essas verificações como uma rotina parametrizada e testável.

## Pipeline

```mermaid
flowchart LR
    C[AuditConfig<br/>período, fluxos, APIs, atributos] --> B
    E[(eventos)] --> B[base<br/>filtra período + left_semi no catálogo<br/>from_json → extras_map]
    B --> COV[coverage<br/>cobertura + left_anti]
    B --> SEM[semistructured<br/>explode, inventário, valores]
    B --> INS[instrumentation<br/>countDistinct + collect_set]
    B --> INT[integrations<br/>split + regex + joins]
    B --> COM[completeness<br/>grade ou flags]
    T[(transações)] --> DIM[dimension<br/>left_semi]
    COV & SEM & INS & INT & COM & DIM --> R[report<br/>unionByName → alertas]
```

## Como rodar

```bash
pip install -r requirements.txt        # PySpark 3.5.3 + pytest; precisa de Java 17 ou 21
cd src && python -m cdq                # roda a auditoria nos dados sintéticos
cd .. && pytest                        # 54 testes (~50 s em local[2])
python scripts/benchmark_completude.py # comparação local entre duas abordagens de completude
```

## Mapa do código

| Módulo | O que faz | Técnicas de Spark |
|---|---|---|
| `config.py` | Parâmetros validados antes de qualquer processamento (período, fluxos, APIs, atributos) | dataclass imutável, falha cedo |
| `base.py` | Filtra o período e restringe ao catálogo; converte `extras` em mapa | `left_semi`, `from_json` + `MapType` |
| `coverage.py` | Volume e intervalo por categoria; categorias esperadas sem evento | `groupBy/min/max`, `left_anti` |
| `semistructured.py` | Inventário de chaves, variantes de grafia, valores de uma propriedade, JSON não interpretado | `explode`, `lower/trim`, `distinct` |
| `instrumentation.py` | Categorias que apontam para mais de um estado | `countDistinct`, `collect_set`, `left_semi` |
| `integrations.py` | Extrai API e bloco da ação textual; APIs ausentes, multibloco, fora do catálogo e ações malformadas | `split`, `regexp`, `try_element_at`, `left_anti` |
| `completeness.py` | % de preenchimento por categoria e atributo, em duas implementações | `crossJoin` + `left_anti`; `exists` + agregação condicional |
| `dimension.py` | Transações das categorias monitoradas | `left_semi` |
| `report.py` | Consolida todas as regras em um único relatório | `unionByName` |
| `pipeline.py` | `auditar(...)` orquestra tudo e devolve `ResultadoAuditoria` | |

Cada função tem docstring com a regra de negócio e o motivo da técnica escolhida. Detalhes em [`docs/`](docs/).

## O que veio do projeto profissional e o que é evolução da demo

Esta separação é intencional, para não misturar o que foi feito no trabalho com o que foi acrescentado depois, só neste repositório.

| Item | Origem |
|---|---|
| Parametrização por período, categorias, APIs e atributos | Projeto profissional |
| Cobertura (min/max por categoria) e categorias ausentes via `left_anti` | Projeto profissional |
| `from_json` + `MapType` + `explode` para inventário de atributos | Projeto profissional (apenas nomes de chaves) |
| `lower/trim` em `LastFeature` e valores distintos | Projeto profissional |
| `countDistinct` + `collect_set` para categorias com mais de um estado | Projeto profissional |
| `split` da ação para extrair API e bloco; filtro de dimensão | Projeto profissional |
| Anti join para **APIs ausentes** | Evolução da demo |
| Detecção de **ação malformada** e **JSON não interpretado** | Evolução da demo |
| Variantes de grafia das chaves (`variantes_de_chave`) | Evolução da demo |
| **Completude** por categoria e atributo (grade `crossJoin` e versão `exists`) | Evolução da demo |
| Relatório único com `unionByName` | Evolução da demo |
| Validação de configuração, módulos, gerador de volume, benchmark e **testes** | Evolução da demo |

O código original, em um único arquivo, está em [`exemplos/auditoria_monolitica.py`](exemplos/auditoria_monolitica.py), e um teste de regressão garante que a versão modular produz as mesmas saídas.

## Resultado de exemplo

Saída real de `python -m cdq` sobre os 13 eventos sintéticos (trecho):

```
== ausentes                       == duplicidades
categoria        fluxo            categoria    qtd_estados  estados
pix_confirmacao  pagamento        fatura_menu  2            [menu_a, menu_b]
fatura_pdf       fatura

== alertas (resumo)
evento_ausente | categoria_multiestado | api_ausente | api_multibloco
api_nao_catalogada | acao_malformada | extras_nao_interpretado | atributo_ausente
```

Mais exemplos de entrada e saída em [`docs/exemplos-entrada-saida.md`](docs/exemplos-entrada-saida.md).

## Testes

54 testes em `tests/`, executados em Spark 3.5.3 local:

- **configuração:** validações e mensagens de erro;
- **cada módulo:** casos de borda (período fechado à esquerda e aberto à direita, categoria repetida no catálogo, valores vazios/nulos, JSON inválido, `{}`, ações sem bloco, chaves com espaços);
- **comportamento do `from_json`** documentado em testes;
- **equivalência** entre as duas implementações de completude;
- **regressão** contra o código monolítico original;
- **ponta a ponta** sobre o conjunto sintético.

## Como a IA foi usada

Usei IA como assistente para estruturar o código em módulos, escrever testes e documentação. As regras de negócio, as decisões sobre o que mostrar e o que deixar de fora, e a separação entre projeto profissional e evolução da demo são minhas. O código foi executado e os testes passam, mas o Spark só foi exercitado em modo local.

## Limitações

- **Nada aqui foi medido em produção.** Não há volume real, ganho de tempo ou correção comprovada associados a este repositório.
- Os testes e o benchmark rodam em `local[2]` com dados sintéticos. O benchmark compara as duas abordagens entre si; não é estimativa para cluster.
- Os atributos obrigatórios da demo (`sessionid`, `lastfeature`, `statename`) são uma decisão fictícia, não uma regra real.
- `MapType(string, string)` não interpreta JSON aninhado: o trecho é guardado como texto (ver [`docs/decisoes-tecnicas.md`](docs/decisoes-tecnicas.md)).
- O gerador de volume usa distribuição uniforme; não reproduz skew de dados reais.
