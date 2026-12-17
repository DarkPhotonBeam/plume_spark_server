#!/usr/bin/env python3
# compare: ordered
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.groupBy("c_mktsegment").agg(
	F.avg("c_acctbal").alias("avg_acctbal"),
	F.count("*")
).orderBy(F.col("c_mktsegment").asc()))
