#!/usr/bin/env python3
# NOT over a conjunction
from common import session, emit, fixture
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.filter(~((F.col("amount") > 100) & F.col("is_priority"))).select("order_id", "amount", "is_priority"))
