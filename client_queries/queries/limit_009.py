#!/usr/bin/env python3
# compare: ordered
# a filter between an offset and a limit
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("order_id").offset(5).filter(F.col("amount") > 100).limit(5))
