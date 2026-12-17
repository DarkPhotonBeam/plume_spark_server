#!/usr/bin/env python3
# filter on an alias from the project below
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select(F.col("s_acctbal").alias("a"), "s_suppkey").filter(F.col("a") > 5000))
