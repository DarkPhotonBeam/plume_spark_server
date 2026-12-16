#!/usr/bin/env python3
# two stacked filters
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(F.col("amount") > 10).filter(F.col("status") == "SHIPPED").select("order_id", "amount"))
