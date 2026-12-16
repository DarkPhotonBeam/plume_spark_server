#!/usr/bin/env python3
# compare: ordered
# a global aggregate over no rows: one row, count 0, the rest null
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(F.col("amount") < 0).agg(F.count("*"), F.count("amount"), F.sum("amount"), F.max("amount"), F.avg("amount")))
