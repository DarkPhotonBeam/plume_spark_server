#!/usr/bin/env python3
# compare: ordered
# dropDuplicates() without columns (like distinct())
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("orders"))
emit(df.select("o_orderpriority", "o_orderstatus").dropDuplicates().orderBy("o_orderstatus", "o_orderpriority"))
