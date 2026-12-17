#!/usr/bin/env python3
# the same column selected twice
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select("s_suppkey", F.col("s_suppkey").alias("again"), "s_acctbal"))
