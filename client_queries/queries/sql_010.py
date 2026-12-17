#!/usr/bin/env python3
# compare: ordered
from common import session, emit, data

spark = session()
orders = spark.read.parquet(data('small.parquet'))
orders.filter(orders.amount > 100).createOrReplaceTempView("big_orders")
emit(
	spark.sql("SELECT status, count(*) AS n, max(amount) FROM Big_Orders GROUP BY status ORDER BY status")
)
