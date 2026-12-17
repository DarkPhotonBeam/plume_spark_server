#!/usr/bin/env python3
from common import session, emit, data

spark = session()
src = data('small.parquet')
emit(
	spark.sql(f"SELECT order_id FROM parquet.`{src}`")
)
