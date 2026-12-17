#!/usr/bin/env python3
# compare: ordered
from common import session, emit, data

spark = session()
orders = data('small.parquet')
customers = data('customers_small.parquet')
emit(
	spark.sql(f"""
		WITH big AS (SELECT customer_id, amount FROM parquet.`{orders}` WHERE amount > 50),
		     per_customer AS (SELECT customer_id, count(*) AS n, sum(amount) AS total FROM big GROUP BY customer_id)
		SELECT p.customer_id, p.n, p.total, c.name
		FROM per_customer p JOIN parquet.`{customers}` c ON p.customer_id = c.customer_id
		ORDER BY p.total DESC, p.customer_id
		LIMIT 10
	""")
)
