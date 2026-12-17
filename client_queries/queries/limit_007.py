#!/usr/bin/env python3
# compare: ordered
# stacked offsets add up
from common import session, emit, tpch

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.orderBy("s_suppkey").offset(2).offset(3).limit(4))
