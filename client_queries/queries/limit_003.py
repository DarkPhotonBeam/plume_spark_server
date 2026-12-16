#!/usr/bin/env python3
# compare: ordered
# an offset without a limit
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("order_id").offset(3))
