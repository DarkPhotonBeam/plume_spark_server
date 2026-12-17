#!/usr/bin/env python3
# left semi join
from common import session, emit, tpch

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(c.join(o.filter(o.o_totalprice > 450000), c.c_custkey == o.o_custkey, "left_semi"))
