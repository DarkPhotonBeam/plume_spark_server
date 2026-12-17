#!/usr/bin/env python3
# decimal * with decimals, integral columns and literals
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
t = spark.read.parquet(fixture("decimals.parquet", remote=True))
emit(t.select("i32", (F.col("dec") * F.col("dec")).alias("a"), (F.col("dec") * 2).alias("b"),
    (F.col("dec") * F.lit(D("0.05"))).alias("c"), (F.col("dec") * F.col("i32")).alias("d")))
