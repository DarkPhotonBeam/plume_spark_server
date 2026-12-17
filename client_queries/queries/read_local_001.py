#!/usr/bin/env python3
# local parquet joined with remote parquet
from common import session, emit, tpch

spark = session()
s = spark.read.parquet(tpch("supplier", local=True))
n = spark.read.parquet(tpch("nation"))
emit(s.join(n, s.s_nationkey == n.n_nationkey).select("s_suppkey", "s_name", "s_acctbal", "n_name"))
