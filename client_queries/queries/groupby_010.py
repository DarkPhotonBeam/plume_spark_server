#!/usr/bin/env python3
# compare: ordered
# a filter on an aggregate (HAVING)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("orders"))
emit(df.groupBy("o_custkey").agg(F.count("*").alias("n")).filter(F.col("n") > 30).orderBy("o_custkey"))
