#!/usr/bin/env python3
# a literal next to a column
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select(F.lit(1).alias("one"), "order_id"))
