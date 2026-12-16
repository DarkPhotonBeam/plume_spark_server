#!/usr/bin/env python3
# compare: ordered
# distinct() (an aggregate with keys only)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select("status", "is_priority").distinct().orderBy("status", "is_priority"))
