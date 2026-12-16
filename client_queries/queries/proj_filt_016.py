#!/usr/bin/env python3
# NOT over a conjunction
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(~((F.col("amount") > 100) & F.col("is_priority"))).select("order_id", "amount", "is_priority"))
