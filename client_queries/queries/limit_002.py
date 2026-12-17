#!/usr/bin/env python3
# compare: ordered
# a filter above a limit: it must not be pushed below it
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").limit(10).select("s_acctbal", "s_nationkey", "s_name").filter(F.col("s_acctbal") < 5000))
