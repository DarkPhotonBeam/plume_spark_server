#!/usr/bin/env python3
# compare: ordered
# an offset past a limit's rows (0 rows)
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").limit(10).offset(20))
