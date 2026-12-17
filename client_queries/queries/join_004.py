#!/usr/bin/env python3
# right outer join
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(o.filter(o.o_totalprice > 400000).join(c, o.o_custkey == c.c_custkey, "right").select(c.c_custkey, c.c_mktsegment, o.o_orderkey))
