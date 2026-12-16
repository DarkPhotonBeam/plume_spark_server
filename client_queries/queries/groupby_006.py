#!/usr/bin/env python3
# compare: ordered
# sum over a bigint column
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy("is_priority").agg(F.sum("order_id")).orderBy("is_priority"))
