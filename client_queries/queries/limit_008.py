#!/usr/bin/env python3
# compare: ordered
# stacked limits: the smaller wins
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("order_id").limit(20).limit(5))
