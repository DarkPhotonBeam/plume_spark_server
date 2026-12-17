#!/usr/bin/env python3
from common import session, emit, data

spark = session()
src = data('small.parquet')
emit(
	spark.sql(f"SELECT DISTINCT customer_id, status FROM parquet.`{src}` WHERE NOT is_priority")
)
