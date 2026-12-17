#!/usr/bin/env python3
# compare: ordered
from common import session, emit, tpch

spark = session()
orders = tpch("orders")
customers = tpch("customer")
emit(
	spark.sql(f"""
		SELECT c.c_mktsegment, count(DISTINCT o.o_custkey) AS customers, max(o.o_totalprice)
		FROM parquet.`{orders}` o JOIN parquet.`{customers}` c ON o.o_custkey = c.c_custkey
		GROUP BY 1
		ORDER BY 2 DESC, 1
	""")
)
