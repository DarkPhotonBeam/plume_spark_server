#!/usr/bin/env python3
# compare: ordered
# the order survives a filter above the sort
from common import session, emit, fixture
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.orderBy("amount", "order_id").filter(F.col("amount") > 100))
