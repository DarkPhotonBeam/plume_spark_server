#!/usr/bin/env python3
# compare: ordered
# a project over an aggregate, reordering
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy("status").agg(F.max("amount").alias("mx"), F.count("*").alias("n")).select("n", "status", "mx").orderBy("status"))
