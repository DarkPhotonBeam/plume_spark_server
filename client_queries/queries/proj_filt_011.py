#!/usr/bin/env python3
# a literal next to a column
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select(F.lit(1).alias("one"), "s_suppkey"))
