#!/usr/bin/env python3
# compare: ordered
# several keys with explicit null orders
from common import session, emit, fixture
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.orderBy(F.col("status").asc_nulls_first(), F.col("amount").desc_nulls_last(), F.col("order_id").desc()))
