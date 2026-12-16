#!/usr/bin/env python3
# compare: ordered
# limit, then offset: take 10, skip 5 (5 rows)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("order_id").limit(10).offset(5))
