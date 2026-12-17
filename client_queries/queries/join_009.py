#!/usr/bin/env python3
# a join with only a non-equi condition (keyless + residual)
from common import session, emit, tpch

spark = session()
s = spark.read.parquet(tpch("supplier"))
n = spark.read.parquet(tpch("nation"))
emit(s.filter(s.s_suppkey < 40).join(n, s.s_nationkey < n.n_nationkey).select(s.s_suppkey, s.s_nationkey, n.n_nationkey))
