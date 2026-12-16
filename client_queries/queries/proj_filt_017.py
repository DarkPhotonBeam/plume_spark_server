#!/usr/bin/env python3
# string ordering comparisons: DELIVERED and NEW (the >= bound matches, the < bound does not)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter((F.col("status") >= "DELIVERED") & (F.col("status") < "PAID")).select("order_id", "status"))
