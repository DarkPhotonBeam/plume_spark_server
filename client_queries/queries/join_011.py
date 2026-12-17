#!/usr/bin/env python3
# a computed equi key (appended key column)
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(o.filter(o.o_orderkey < 1200).join(c, (o.o_custkey + 1) == c.c_custkey).select(o.o_orderkey, o.o_custkey, c.c_custkey))
