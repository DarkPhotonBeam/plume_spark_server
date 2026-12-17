#!/usr/bin/env python3
from common import session, emit, tpch

spark = session()
orders = tpch("orders")
customers = tpch("customer")
emit(
	spark.sql(f"""
		SELECT o.o_orderkey, c.c_name, c.c_mktsegment, o.o_totalprice
		FROM parquet.`{orders}` AS o
		JOIN parquet.`{customers}` c ON o.o_custkey = c.c_custkey
		WHERE o.o_totalprice > 400000
	""")
)
