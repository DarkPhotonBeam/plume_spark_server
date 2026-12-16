#!/usr/bin/env python3
# compare: ordered
# a filter on an aggregate (HAVING)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy("customer_id").agg(F.count("*").alias("n")).filter(F.col("n") > 3).orderBy("customer_id"))
