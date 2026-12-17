#!/usr/bin/env python3
# string ordering comparisons: BUILDING and FURNITURE (the >= bound matches, the < bound does not)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.filter((F.col("c_mktsegment") >= "BUILDING") & (F.col("c_mktsegment") < "HOUSEHOLD")).select("c_custkey", "c_mktsegment"))
