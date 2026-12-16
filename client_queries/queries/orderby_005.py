#!/usr/bin/env python3
# compare: ordered
# the order survives a project above the sort
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy(F.col("order_id").desc()).select("amount", "order_id"))
