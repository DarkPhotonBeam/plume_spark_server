#!/usr/bin/env python3
# compare: ordered
# an offset past all rows, without a sort (0 rows)
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.offset(1000000))
