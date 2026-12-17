#!/usr/bin/env python3
from common import session, emit, fixture

spark = session()
src = fixture("orders.parquet", remote=True)
emit(
	spark.sql(f"SELECT DISTINCT customer_id, status FROM parquet.`{src}` WHERE NOT is_priority")
)
