#!/usr/bin/env python3
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
src = data('small.parquet')
sql = f"SELECT order_id FROM '{src}'"
emit(
	spark.sql(sql)
)
