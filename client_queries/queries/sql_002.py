#!/usr/bin/env python3
from common import session, emit, tpch

spark = session()
src = tpch("customer")
emit(
	spark.sql(f"""
		SELECT c_custkey, c_acctbal * 2 AS doubled
		FROM parquet.`{src}`
		WHERE c_acctbal BETWEEN 50 AND 500 AND c_mktsegment <> 'BUILDING'
		ORDER BY c_acctbal DESC, c_custkey
		LIMIT 10 OFFSET 2
	""")
)
