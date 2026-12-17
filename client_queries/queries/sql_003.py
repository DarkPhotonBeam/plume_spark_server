#!/usr/bin/env python3
from common import session, emit, data

spark = session()
orders = data('small.parquet')
customers = data('customers_small.parquet')
emit(
	spark.sql(f"""
		SELECT o.order_id, c.name, c.country, o.amount
		FROM parquet.`{orders}` AS o
		JOIN parquet.`{customers}` c ON o.customer_id = c.customer_id
		WHERE o.amount > 100
	""")
)
