#!/usr/bin/env python3
# compare: ordered
# a global aggregate (no keys)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.agg(F.count("*"), F.sum("amount"), F.min("amount"), F.max("amount"), F.avg("amount")))
