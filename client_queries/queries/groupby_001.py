#!/usr/bin/env python3
# compare: ordered
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
emit(spark.read.parquet(data("small.parquet")).groupBy("status").agg(
	F.avg("amount").alias("avg_amount"),
	F.count("*")
).orderBy(F.col("status").asc()))
