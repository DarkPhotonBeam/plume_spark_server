#!/usr/bin/env python3
# compare: ordered
# an aggregate over a limit
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.orderBy("c_custkey").limit(100).groupBy("c_mktsegment").agg(F.sum("c_acctbal"), F.count("*")).orderBy("c_mktsegment"))
