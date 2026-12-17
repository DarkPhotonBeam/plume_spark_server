#!/usr/bin/env python3
# cross join
from common import session, emit, tpch

spark = session()
n = spark.read.parquet(tpch("nation"))
r = spark.read.parquet(tpch("region"))
emit(n.filter(n.n_nationkey < 6).select("n_nationkey", "n_name").crossJoin(r.filter(r.r_regionkey < 4).select("r_regionkey", "r_name")))
