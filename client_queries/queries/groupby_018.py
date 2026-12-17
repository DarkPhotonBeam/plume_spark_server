#!/usr/bin/env python3
# compare: ordered
# a group key that only renames a column, then a filter on it
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.groupBy(F.col("c_mktsegment").alias("s")).agg(F.count("*").alias("n")).filter(F.col("s") != "BUILDING").orderBy("s"))
