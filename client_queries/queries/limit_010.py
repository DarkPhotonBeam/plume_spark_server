#!/usr/bin/env python3
# compare: ordered
# limit 0 (0 rows)
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").limit(0))
