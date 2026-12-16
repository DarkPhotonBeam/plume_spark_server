#!/usr/bin/env python3
# computed columns (arithmetic), filtered on one of them
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select((F.col("amount") - 2).alias("d"), (F.col("order_id") + 1).alias("next_id"), "status").filter(F.col("d") > 50))
