#!/usr/bin/env python3
# compare: ordered
# a global aggregate over no rows: one row, count 0, the rest null
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.filter(F.col("c_acctbal") < -1000).agg(F.count("*"), F.count("c_acctbal"), F.sum("c_acctbal"), F.max("c_acctbal"), F.avg("c_acctbal")))
