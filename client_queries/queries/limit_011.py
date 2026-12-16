#!/usr/bin/env python3
# compare: ordered
# an offset past all rows, without a sort (0 rows)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.offset(1000000))
