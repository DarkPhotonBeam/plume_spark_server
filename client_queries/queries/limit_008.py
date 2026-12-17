#!/usr/bin/env python3
# compare: ordered
# stacked limits: the smaller wins
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").limit(20).limit(5))
