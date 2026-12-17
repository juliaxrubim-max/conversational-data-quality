# Performance: o que importa e o que foi (e não foi) medido

## Medição real, local e sintética

`scripts/benchmark_completude.py`, 500 mil eventos sintéticos, Spark 3.5.3 em `local[2]`, 3 repetições:

| Abordagem | Mínimo | Mediana |
|---|---|---|
| Grade (`crossJoin` + `left_anti`) | 3,23 s | 3,55 s |
| Flags (`exists`, uma passagem) | 0,83 s | 0,91 s |

Leitura honesta: as duas abordagens dão o mesmo resultado (há teste), e a de flags foi cerca de 4 vezes mais rápida **nesta máquina, com estes dados**. Isso não vale para cluster, para dados reais nem para o projeto profissional, onde não houve medição de tempo.

## Conceitos que guiaram o código

- **Execução preguiçosa:** nada roda até uma ação (`count`, `collect`, `show`). `auditar` só monta planos; o custo aparece ao consumir cada resultado.
- **Shuffle:** `groupBy`, `distinct`, `join` e `countDistinct` redistribuem dados. Em local, `spark.sql.shuffle.partitions=2` nos testes evita 200 partições minúsculas.
- **Reuso:** a base com `extras_map` alimenta vários resultados. Em volume real, `persist` nela evitaria reler e reparsear o JSON a cada ação. O benchmark usa `cache()` por isso.
- **Broadcast:** catálogo, lista de APIs e grade de combinações são pequenos; o Spark tende a transmiti-los (`broadcast join`) em vez de embaralhar a tabela grande. Em volume real, `explain("formatted")` confirma.
- **AQE (Adaptive Query Execution):** ajusta partições e estratégia de join em tempo de execução, e ajuda quando a distribuição não é uniforme.
- **Skew:** categorias muito dominantes concentram trabalho em poucas tasks. O gerador de volume é uniforme e **não reproduz** isso.
- **Evitar `collect`:** só nos testes e em resultados pequenos. O relatório fica como DataFrame.
- **Funções nativas em vez de UDF Python:** `from_json`, `explode`, `exists` rodam na JVM; uma UDF serializaria cada linha para o Python.

## Como investigar em volume real

1. `df.explain("formatted")`: procurar `Exchange` (shuffle) e `BroadcastHashJoin`.
2. Spark UI: tempo por stage, tamanho de shuffle, tasks desbalanceadas.
3. Comparar o plano antes e depois de cada mudança.

## O que **não** se pode afirmar

Nenhum ganho de tempo, redução de custo ou volume processado do projeto profissional foi medido ou é alegado aqui.
