#!/usr/bin/env python3
# two stacked filters
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.filter(F.col("c_acctbal") > 5000).filter(F.col("c_mktsegment") == "MACHINERY").select("c_custkey", "c_acctbal"))
