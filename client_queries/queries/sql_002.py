#!/usr/bin/env python3
from common import session, emit, data

spark = session()
src = data('small.parquet')
emit(
	spark.sql(f"""
		SELECT order_id, amount * 2 AS doubled
		FROM parquet.`{src}`
		WHERE amount BETWEEN 50 AND 500 AND status <> 'cancelled'
		ORDER BY amount DESC, order_id
		LIMIT 10 OFFSET 2
	""")
)
