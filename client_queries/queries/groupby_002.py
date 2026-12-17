#!/usr/bin/env python3
# compare: ordered
# a global aggregate (no keys)
from common import session, emit, fixture
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.agg(F.count("*"), F.sum("amount"), F.min("amount"), F.max("amount"), F.avg("amount")))
