#!/usr/bin/env python3
# compare: ordered
# a group key that only renames a column, then a filter on it
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy(F.col("status").alias("s")).agg(F.count("*").alias("n")).filter(F.col("s") != "PAID").orderBy("s"))
