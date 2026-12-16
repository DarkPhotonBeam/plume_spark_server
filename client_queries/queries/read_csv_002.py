#!/usr/bin/env python3
# compare: ordered
# remote CSV with header + inferSchema, filtered and aggregated
from common import session, emit, fixture
from pyspark.sql import functions as F

spark = session()
orders = spark.read.options(header=True, inferSchema=True).csv(fixture("orders.csv", remote=True))
emit(orders.filter(F.col("is_priority")).groupBy("status").agg(
	F.avg("amount").alias("avg_amount"),
	F.count("*")
).orderBy(F.col("status").asc()))
