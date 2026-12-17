#!/usr/bin/env python3
# decimal / (computed as double, cast to Spark's decimal type)
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
t = spark.read.parquet(fixture("decimals.parquet", remote=True))
emit(t.select("i32", (F.col("dec") / 7).alias("a"), (F.col("dec") / (F.col("dec") + 1)).alias("b"),
    (F.col("dec") / F.lit(D("0.3"))).alias("c")))
