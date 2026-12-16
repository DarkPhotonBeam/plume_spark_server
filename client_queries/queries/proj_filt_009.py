#!/usr/bin/env python3
# the same column selected twice
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select("order_id", F.col("order_id").alias("again"), "amount"))
