#!/usr/bin/env python3
# integer / (always double) and % (integral)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select("order_id", (F.col("order_id") / 7).alias("q"), (F.col("order_id") % 7).alias("r"), (F.col("customer_id") % 3).alias("c3")))
