#!/usr/bin/env python3
# a date literal as a column
from common import session, emit, tpch
from pyspark.sql import functions as F
from datetime import date

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select(F.lit(date(2025, 7, 1)).alias("d"), "s_suppkey").filter(F.col("s_suppkey") < 20))
