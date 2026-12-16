#!/usr/bin/env python3
# compare: ordered
# about one group per row
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy("order_id").agg(F.count("*").alias("n"), F.max("amount")).orderBy("order_id"))
