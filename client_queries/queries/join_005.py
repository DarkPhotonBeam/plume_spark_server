#!/usr/bin/env python3
# full outer join, unmatched rows on both sides
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(o.filter(o.o_totalprice > 450000).join(c.filter(c.c_custkey < 75000), o.o_custkey == c.c_custkey, "full").select(o.o_orderkey, c.c_custkey, c.c_name))
