#!/usr/bin/env python3
# conjunction of predicates on different columns
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter((F.col("amount") > 50) & (F.col("customer_id") < 100)).select("order_id"))
