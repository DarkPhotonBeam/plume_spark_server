#!/usr/bin/env python3
# a left outer join with a one-sided condition (must not filter the left input)
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(c.filter(c.c_custkey < 50).join(o, (c.c_custkey == o.o_custkey) & (o.o_totalprice > 200000), "left").select(c.c_custkey, o.o_orderkey, o.o_totalprice))
