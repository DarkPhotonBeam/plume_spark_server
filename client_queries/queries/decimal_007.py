#!/usr/bin/env python3
# sum, avg, min, max of a decimal column
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
t = spark.read.parquet(fixture("decimals.parquet", remote=True))
emit(t.agg(F.sum("dec").alias("s"), F.avg("dec").alias("a"), F.min("dec").alias("mn"), F.max("dec").alias("mx"),
    F.sum(F.col("dec") * 2).alias("s2")))
