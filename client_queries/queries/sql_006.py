#!/usr/bin/env python3
# compare: ordered
from common import session, emit, tpch

spark = session()
src = tpch("customer")
emit(
	spark.sql(f"""
		SELECT c_mktsegment, count(*) AS n, sum(c_acctbal) AS total, avg(c_acctbal), max(c_acctbal) - min(c_acctbal) AS spread
		FROM parquet.`{src}`
		WHERE c_acctbal > 10
		GROUP BY c_mktsegment
		HAVING count(*) > 1
		ORDER BY total DESC
	""")
)
