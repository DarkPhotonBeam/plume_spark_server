#!/usr/bin/env python3
# left anti join (customers without orders)
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(c.join(o, c.c_custkey == o.o_custkey, "left_anti"))
