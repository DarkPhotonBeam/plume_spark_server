#!/usr/bin/env python3
# compare: ordered
# about one group per row
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.groupBy("s_suppkey").agg(F.count("*").alias("n"), F.max("s_acctbal")).orderBy("s_suppkey"))
