#!/usr/bin/env python3
# compare: ordered
from common import session, emit, data

spark = session()
src = data('small.parquet')
emit(
	spark.sql(f"""
		SELECT status, count(*) AS n, sum(amount) AS total, avg(amount), max(amount) - min(amount) AS spread
		FROM parquet.`{src}`
		WHERE amount > 10
		GROUP BY status
		HAVING count(*) > 1
		ORDER BY total DESC
	""")
)
