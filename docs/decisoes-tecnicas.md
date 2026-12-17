# Decisões técnicas

Para cada decisão: o que foi escolhido, as alternativas, o impacto e a limitação. Os testes citados estão em `tests/`.

## 1. Restringir ao catálogo: `left_semi` em vez de `isin` ou `inner join`

- **Original:** filtro com `isin` sobre a lista de categorias.
- **Demo:** `left_semi` contra as categorias distintas do catálogo.
- **Por quê:** `isin` embute a lista no plano e escala mal com listas grandes; `inner join` multiplica linhas se o catálogo tiver a categoria repetida (a mesma categoria em dois fluxos). O `left_semi` devolve só colunas da esquerda e nunca multiplica.
- **Teste:** `test_catalogo_com_categoria_repetida_nao_multiplica_eventos` mostra o inner join dobrando a contagem e o semi join não.
- **Limitação:** exige um DataFrame de catálogo; para 3 ou 4 valores fixos, `isin` é mais simples e igualmente correto.

## 2. Categorias ausentes: `left_anti`

Alternativas: `NOT IN` e `left join` + `isNull`. `NOT IN` tem semântica traiçoeira com `NULL` (se a subconsulta tiver `NULL`, nada é retornado). O `left join ... isNull` funciona, mas carrega colunas desnecessárias. O `left_anti` expressa a intenção e só devolve colunas do catálogo. O resultado tem apenas `categoria` e `fluxo`, por natureza do anti join.

## 3. `extras` como mapa: `from_json(MapType(string, string))`

| Opção | Vantagem | Problema |
|---|---|---|
| `MapType` | Descobre chaves que ninguém previu; permite inventário | Valores viram texto; aninhado vira texto |
| Schema fixo (`StructType`) | Tipos corretos, colunas nomeadas | Chaves novas somem em silêncio |
| `get_json_object` | Simples para 1 ou 2 chaves | Reparseia o JSON a cada chamada |

Escolhi `MapType` porque o objetivo é **auditar o que existe**, inclusive o inesperado. Comportamento observado no Spark 3.5.3 (cobertos por `tests/test_semiestruturados.py`):

| Entrada | Resultado |
|---|---|
| `{"a":"x"}` | mapa `{a -> x}` |
| `{"a":{"b":1}}` | mapa com `a -> {"b":1}` (texto, **não** nulo) |
| `{"a":1,"b":true}` | valores `"1"` e `"true"` |
| `{"a":null}` | `a -> NULL` |
| `{}` | mapa vazio (não é nulo) |
| `[1,2]`, `""`, `{invalid`, `NULL` | mapa **nulo** |

Consequência: `json_invalido` só pega malformado, não-objeto, vazio e nulo. O `{}` é capturado pela **completude** (todos os atributos ausentes).

## 4. `explode` e normalização de chaves

`explode` sobre o mapa gera uma linha por par chave/valor e **descarta mapas vazios ou nulos** (comportamento do `explode`, não do `explode_outer`). A chave é normalizada com `lower(trim(...))` porque o mesmo atributo chega como `LastFeature` e ` lastFeature `. O **valor** só leva `trim`: a capitalização é preservada para não esconder inconsistência real. A função `variantes_de_chave` mostra quais grafias existem.

## 5. Estados por categoria: `countDistinct` + `collect_set`

`countDistinct` decide se há mais de um estado; `collect_set` traz a evidência, com `sort_array` para a saída ser determinística. Repetir o mesmo estado não é duplicidade (teste dedicado). Limitação: `collect_set` junta os valores na memória de um executor por grupo; com milhões de estados distintos por categoria seria preciso limitar.

## 6. Parsing da ação das integrações

Formato esperado: `api|bloco|status`. Uso `split` com delimitador **escapado** (`re.escape`), porque `split` interpreta regex e `|` é metacaractere. `try_element_at` devolve `NULL` quando falta posição, em vez de falhar, o que permite classificar a ação como malformada. Uma API fora do catálogo é marcada como tal, e uma API esperada sem registros é achada por `left_anti`.

## 7. Completude: grade vs. flags

- **Grade:** gera todas as combinações categoria × atributo (`crossJoin` de dimensões pequenas) e subtrai o que está preenchido com `left_anti`. Vantagem: o resultado nomeia **cada evento faltante** (`faltantes_grade`), útil para investigar. Custo: explode e join por evento.
- **Flags:** uma passagem com `exists` sobre `map_entries` e agregação condicional por atributo, unidas por `unionByName`. Mais barata, mas só devolve contagens.
- **Equivalência:** `test_grade_e_flags_dao_o_mesmo_resultado`.
- **Por que `exists` e não `transform_keys`:** `transform_keys` falha com chaves duplicadas após a normalização (`A` e `a` no mesmo JSON). O teste `test_flags_funcionam_com_chaves_repetidas_no_json` cobre isso.
- **Regra de "preenchido":** chave normalizada presente, valor não nulo e não vazio após `trim`. JSON inválido ou `{}` contam como todos os atributos ausentes.

## 8. Consolidação: `unionByName`

`union` casa colunas por posição; um relatório montado de fontes diferentes quebra em silêncio se a ordem mudar. `unionByName` casa por nome e falha se faltar coluna. Cada regra projeta o mesmo esquema `(regra, entidade, evidencia)`.

## 9. Validação de configuração

`AuditConfig` é imutável e valida na criação: período coerente, listas não vazias, itens limpos e sem repetição, delimitador de um caractere. Erros de parâmetro aparecem antes de qualquer job Spark.

## Alternativas não implementadas

- **Spark SQL puro:** equivalente em quase tudo; escolhi a API de DataFrame para compor funções testáveis.
- **Great Expectations / Deequ:** são a escolha natural em produção para regras declarativas. Aqui o objetivo é mostrar a lógica por baixo.
- **Schema evolution e Delta:** fora do escopo.
