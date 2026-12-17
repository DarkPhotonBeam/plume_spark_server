#!/usr/bin/env python3
# integer / (always double) and % (integral)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select("s_suppkey", (F.col("s_suppkey") / 7).alias("q"), (F.col("s_suppkey") % 7).alias("r"), (F.col("s_nationkey") % 3).alias("c3")))
