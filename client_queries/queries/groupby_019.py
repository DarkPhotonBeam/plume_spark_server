#!/usr/bin/env python3
# compare: ordered
# aggregates over arithmetic and a computed key
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy((F.col("order_id") % 3).alias("bucket")).agg(F.sum(F.col("amount") * 2).alias("s"), F.avg(F.col("customer_id") - 1).alias("a"), F.count("*")).orderBy("bucket"))
