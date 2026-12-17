#!/usr/bin/env python3
from common import session, emit, tpch

spark = session()
src = tpch("customer")
emit(
	spark.sql(f"SELECT count(*), count(DISTINCT c_mktsegment), sum(c_acctbal) FROM parquet.`{src}`")
)
