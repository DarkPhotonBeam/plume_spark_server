#!/usr/bin/env python3
# compare: ordered
# the order survives a filter above the sort
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("amount", "order_id").filter(F.col("amount") > 100))
