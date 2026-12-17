#!/usr/bin/env python3
# decimal unary minus and arithmetic with a double (double result)
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
t = spark.read.parquet(fixture("decimals.parquet", remote=True))
emit(t.select("i32", (-F.col("dec")).alias("neg"), (F.col("dec") + 0.5).alias("dbl")))
