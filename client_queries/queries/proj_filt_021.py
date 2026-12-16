#!/usr/bin/env python3
# a date literal as a column
from common import session, emit, data
from pyspark.sql import functions as F
from datetime import date
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select(F.lit(date(2025, 7, 1)).alias("d"), "order_id").filter(F.col("order_id") < 20))
