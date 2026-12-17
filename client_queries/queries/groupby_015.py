#!/usr/bin/env python3
# compare: ordered
# a computed group key (aliased)
from common import session, emit, fixture
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.groupBy((F.col("amount") > 100).alias("big")).agg(F.count("*"), F.sum("amount")).orderBy("big"))
