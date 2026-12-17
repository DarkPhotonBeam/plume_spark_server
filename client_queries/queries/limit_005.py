#!/usr/bin/env python3
# compare: ordered
# limit, then offset: take 10, skip 5 (5 rows)
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").limit(10).offset(5))
