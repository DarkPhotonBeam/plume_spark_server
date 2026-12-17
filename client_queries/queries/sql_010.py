#!/usr/bin/env python3
# compare: ordered
from common import session, emit, tpch

spark = session()
orders = spark.read.parquet(tpch("orders"))
orders.filter(orders.o_totalprice > 200000).createOrReplaceTempView("big_orders")
emit(
	spark.sql("SELECT o_orderstatus, count(*) AS n, max(o_totalprice) FROM Big_Orders GROUP BY o_orderstatus ORDER BY o_orderstatus")
)
