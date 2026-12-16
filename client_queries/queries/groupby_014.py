#!/usr/bin/env python3
# compare: ordered
# groupBy with no aggregates
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy("status").agg(F.count("*")).select("status").orderBy("status"))
