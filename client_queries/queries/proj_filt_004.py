#!/usr/bin/env python3
# select in non-storage order
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select("is_priority", "order_id", "amount"))
