#!/usr/bin/env python3
# arithmetic in a filter
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter((F.col("amount") * 2 > 500) & ((F.col("order_id") % 2) == 0)).select("order_id", "amount"))
