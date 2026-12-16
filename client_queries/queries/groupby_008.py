#!/usr/bin/env python3
# compare: ordered
# a distinct count (no two-phase split)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy("is_priority").agg(F.countDistinct("customer_id")).orderBy("is_priority"))
