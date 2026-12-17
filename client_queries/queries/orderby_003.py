#!/usr/bin/env python3
# compare: ordered
# a limit, then a sort over its rows
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.orderBy("c_custkey").limit(30).orderBy(F.col("c_mktsegment").asc(), F.col("c_acctbal").desc(), "c_custkey"))
