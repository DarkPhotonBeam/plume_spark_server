#!/usr/bin/env python3
# compare: ordered
from common import session, emit, tpch

spark = session()
orders = tpch("orders")
customers = tpch("customer")
emit(
	spark.sql(f"""
		WITH big AS (SELECT o_custkey, o_totalprice FROM parquet.`{orders}` WHERE o_totalprice > 200000),
		     per_customer AS (SELECT o_custkey, count(*) AS n, sum(o_totalprice) AS total FROM big GROUP BY o_custkey)
		SELECT p.o_custkey, p.n, p.total, c.c_name
		FROM per_customer p JOIN parquet.`{customers}` c ON p.o_custkey = c.c_custkey
		ORDER BY p.total DESC, p.o_custkey
		LIMIT 10
	""")
)
