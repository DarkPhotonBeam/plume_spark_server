#!/usr/bin/env python3
# compare: ordered
# dropDuplicates() without columns (like distinct())
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.select("is_priority", "status").dropDuplicates().orderBy("status", "is_priority"))
