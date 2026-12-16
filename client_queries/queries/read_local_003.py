#!/usr/bin/env python3
# compare: ordered
# local CSV with header + inferSchema, aggregated
from common import session, emit, fixture
from pyspark.sql import functions as F

spark = session()
orders = spark.read.csv(fixture("orders.csv"), header=True, inferSchema=True)
emit(orders.groupBy("status").agg(F.sum("amount").alias("total"), F.count("*")).orderBy("status"))
