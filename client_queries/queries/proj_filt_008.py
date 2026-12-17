#!/usr/bin/env python3
# project over project, reordering
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select("s_suppkey", "s_acctbal", "s_name").select("s_acctbal", "s_suppkey"))
