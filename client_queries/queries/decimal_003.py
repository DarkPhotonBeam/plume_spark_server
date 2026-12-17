#!/usr/bin/env python3
# decimal + and - with decimals, integral columns and integer literals
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
t = spark.read.parquet(fixture("decimals.parquet", remote=True))
emit(t.select("i32", (F.col("dec") + 1).alias("a"), (1 - F.col("dec")).alias("b"),
    (F.col("dec") - F.col("i32")).alias("c"), (F.col("dec") + F.col("dec")).alias("d"),
    (F.col("dec") + F.lit(D("0.005"))).alias("e")))
