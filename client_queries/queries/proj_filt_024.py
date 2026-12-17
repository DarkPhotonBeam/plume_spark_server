#!/usr/bin/env python3
# arithmetic in a filter
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.filter((F.col("s_acctbal") * 2 > 10000) & ((F.col("s_suppkey") % 2) == 0)).select("s_suppkey", "s_acctbal"))
