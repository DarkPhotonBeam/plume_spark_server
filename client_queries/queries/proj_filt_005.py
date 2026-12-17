#!/usr/bin/env python3
# filter on a column that is not selected
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.filter(F.col("s_acctbal") > 5000).select("s_name", "s_suppkey"))
