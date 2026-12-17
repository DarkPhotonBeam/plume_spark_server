#!/usr/bin/env python3
# conjunction of predicates on different columns
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.filter((F.col("s_acctbal") > 5000) & (F.col("s_nationkey") < 5)).select("s_suppkey"))
