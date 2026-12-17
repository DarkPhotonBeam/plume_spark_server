#!/usr/bin/env python3
# an equi key plus a residual predicate across both sides
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(o.filter(o.o_orderkey < 40000).join(c, (o.o_custkey == c.c_custkey) & (o.o_totalprice > c.c_acctbal * 50)).select(o.o_orderkey, o.o_totalprice, c.c_acctbal))
