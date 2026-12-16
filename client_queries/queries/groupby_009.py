#!/usr/bin/env python3
# compare: ordered
# a global distinct count
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.agg(F.countDistinct("status"), F.count("*")))
