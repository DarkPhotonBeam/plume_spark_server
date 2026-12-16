#!/usr/bin/env python3
# project over project, reordering
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select("order_id", "amount", "status").select("amount", "order_id"))
