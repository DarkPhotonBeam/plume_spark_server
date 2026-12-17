#!/usr/bin/env python3
# select in non-storage order
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select("s_acctbal", "s_suppkey", "s_name"))
