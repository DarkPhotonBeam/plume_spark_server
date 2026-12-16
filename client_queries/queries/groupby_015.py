#!/usr/bin/env python3
# compare: ordered
# a computed group key (aliased)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy((F.col("amount") > 100).alias("big")).agg(F.count("*"), F.sum("amount")).orderBy("big"))
