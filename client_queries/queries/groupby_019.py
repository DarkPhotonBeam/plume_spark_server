#!/usr/bin/env python3
# compare: ordered
# aggregates over arithmetic and a computed key
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.groupBy((F.col("s_suppkey") % 3).alias("bucket")).agg(F.sum(F.col("s_acctbal") * 2).alias("s"), F.avg(F.col("s_nationkey") - 1).alias("a"), F.count("*")).orderBy("bucket"))
