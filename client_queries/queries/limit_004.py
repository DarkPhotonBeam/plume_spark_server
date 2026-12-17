#!/usr/bin/env python3
# compare: ordered
# offset, then limit: skip 5, take 10
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").offset(5).limit(10))
