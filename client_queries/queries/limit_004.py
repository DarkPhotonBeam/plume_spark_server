#!/usr/bin/env python3
# compare: ordered
# offset, then limit: skip 5, take 10
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("order_id").offset(5).limit(10))
