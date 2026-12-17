#!/usr/bin/env python3
# a range joined with parquet (bigint id vs int p_size: a cast key)
from common import session, emit, tpch

spark = session()
p = spark.read.parquet(tpch("part"))
r = spark.range(1, 20)
emit(r.join(p, r.id == p.p_size).select("id", "p_partkey", "p_retailprice"))
