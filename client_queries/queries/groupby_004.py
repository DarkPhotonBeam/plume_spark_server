#!/usr/bin/env python3
# compare: ordered
# a grouped aggregate over no rows: no rows
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(F.col("amount") < 0).groupBy("status").count())
