# Projeto profissional × versão demonstrativa

O que existia no trabalho está à esquerda. A coluna da direita é o que foi acrescentado **somente** para este repositório.

| Tema | Projeto profissional | Acrescentado na demo |
|---|---|---|
| Parametrização | Período, categorias e filtros em variáveis | Configuração validada (`AuditConfig`), falha cedo |
| Cobertura | `isin` + `groupBy` com mínimo/máximo; ausentes por `left_anti` | `left_semi` no catálogo (sem multiplicar linhas) |
| JSON de atributos | `from_json` + `map_keys` + `explode` (só nomes) | Valores, variantes de grafia, JSON não interpretado |
| `LastFeature` | `lower/trim` e valores distintos | Teste de normalização e de capitalização preservada |
| Estados por categoria | `countDistinct` + `collect_set` | Evidência ordenada, teste de repetição legítima |
| Integrações | `split` da ação, blocos por API | APIs ausentes por anti join, ações malformadas, API fora do catálogo |
| Dimensão | Filtro das categorias monitoradas | `left_semi` |
| Completude | Não havia | Grade `crossJoin` e versão `exists` |
| Consolidação | DataFrames separados | `unionByName` em relatório único |
| Qualidade | Verificação manual do resultado | 54 testes, regressão contra o original, benchmark local |
| Dados | Reais, privados | Sintéticos, 13 eventos + gerador de volume |

## O que **não** está sendo alegado

- Que os testes existiam no projeto profissional (não existiam; são da demo).
- Ganho de tempo, volume confirmado ou correção comprovada.
- Que a análise de entradas inesperadas faz parte deste projeto (é outro caso).

## Prova de equivalência

`tests/test_regressao_monolito.py` executa o código original (`exemplos/auditoria_monolitica.py`) e a versão modular sobre os mesmos dados e compara 13 saídas. Assim, a refatoração para módulos não mudou o comportamento da parte que veio do original.
