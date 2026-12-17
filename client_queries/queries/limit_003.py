#!/usr/bin/env python3
# compare: ordered
# an offset without a limit
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").offset(3))
