#!/usr/bin/env python3
# compare: ordered
# the order survives a project above the sort
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy(F.col("s_suppkey").desc()).select("s_acctbal", "s_suppkey"))
