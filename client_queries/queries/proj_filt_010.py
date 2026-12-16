#!/usr/bin/env python3
# filter on an alias from the project below
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select(F.col("amount").alias("a"), "order_id").filter(F.col("a") > 100))
