#!/usr/bin/env python3
# a filter matching no rows, then a select
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.filter(F.col("s_acctbal") < -1000).select("s_suppkey"))
