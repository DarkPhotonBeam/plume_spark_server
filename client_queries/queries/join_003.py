#!/usr/bin/env python3
# left outer join on a condition (customers without orders keep null order columns)
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(c.join(o.filter(o.o_orderkey < 40000), c.c_custkey == o.o_custkey, "left").select(c.c_custkey, c.c_name, o.o_orderkey, o.o_totalprice))
