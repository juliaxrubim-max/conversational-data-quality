"""Compara as duas formas de medir completude em dados sintéticos.

    python scripts/benchmark_completude.py [n_eventos]

AVISO: roda em Spark local (2 núcleos) com dados gerados aleatoriamente. Serve para
comparar as duas abordagens entre si na mesma máquina. Não representa tempo em
cluster nem em dados reais, e não é uma medição do projeto profissional.
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import MapType, StringType  # noqa: E402

from cdq import completeness as c, semistructured as s  # noqa: E402
from cdq.synthetic import gerar_volume  # noqa: E402

CHAVES = ["sessionid", "lastfeature", "statename"]


def medir(rotulo, fn, repeticoes=3):
    tempos = []
    for _ in range(repeticoes):
        t0 = time.perf_counter()
        fn()
        tempos.append(time.perf_counter() - t0)
    print(f"{rotulo:<28} min {min(tempos):6.2f}s   mediana {sorted(tempos)[len(tempos) // 2]:6.2f}s")


def main(n):
    spark = SparkSession.builder.master("local[2]").appName("cdq-bench").config("spark.sql.shuffle.partitions", "8").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    bruto = gerar_volume(spark, n)
    base = bruto.withColumn("extras_map", F.from_json("extras", MapType(StringType(), StringType()))).cache()
    print(f"eventos: {base.count():,} (Spark {spark.version}, local[2])")

    pre = s.valores_preenchidos(s.explode_atributos(base))

    def grade():
        falt = c.faltantes_grade(base, pre, CHAVES)
        c.completude_grade(base, falt, CHAVES).collect()

    def flags():
        c.completude_flags(base, CHAVES).collect()

    medir("grade (crossJoin+left_anti)", grade)
    medir("flags (exists, 1 passagem)", flags)
    spark.stop()


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 500_000)
