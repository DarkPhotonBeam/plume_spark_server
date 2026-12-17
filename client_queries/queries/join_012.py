#!/usr/bin/env python3
# keys of different types (int vs bigint: the int side gets a cast key column)
from common import session, emit, tpch

spark = session()
p = spark.read.parquet(tpch("part"))
s = spark.read.parquet(tpch("supplier"))
emit(p.filter(p.p_partkey < 10000).join(s, p.p_size == s.s_suppkey).select("p_partkey", "p_size", "s_suppkey", "s_name"))
