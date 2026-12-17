#!/usr/bin/env python3
# compare: ordered
from common import session, emit, data

spark = session()
orders = data('small.parquet')
customers = data('customers_small.parquet')
emit(
	spark.sql(f"""
		SELECT c.country, count(DISTINCT o.customer_id) AS customers, max(o.amount)
		FROM parquet.`{orders}` o JOIN parquet.`{customers}` c ON o.customer_id = c.customer_id
		GROUP BY 1
		ORDER BY 2 DESC, 1
	""")
)
