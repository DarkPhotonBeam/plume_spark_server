#!/usr/bin/env python3
# compare: ordered
# a filter between an offset and a limit
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").offset(5).filter(F.col("s_acctbal") > 5000).limit(5))
