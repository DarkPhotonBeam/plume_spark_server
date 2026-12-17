#!/usr/bin/env python3
from common import session, emit, tpch

spark = session()
src = tpch("supplier")
emit(
	spark.sql(f"SELECT s_suppkey FROM parquet.`{src}`")
)
