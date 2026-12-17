#!/usr/bin/env python3
# compare: ordered
# a limit over a total order (without one, which rows a limit keeps is undefined)
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").limit(10))
