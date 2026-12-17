#!/usr/bin/env python3
# compare: ordered
# distinct() (an aggregate with keys only)
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("orders"))
emit(df.select("o_orderstatus", "o_orderpriority").distinct().orderBy("o_orderstatus", "o_orderpriority"))
