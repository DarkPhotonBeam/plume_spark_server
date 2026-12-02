#!/usr/bin/env python3
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
orders = spark.read.parquet(data("small.parquet"))
customers = spark.read.parquet(data("customers_small.parquet"))
emit(
orders.join(customers, on="customer_id").select("customer_id", "order_id", "amount", "status", "name", "country", "order_ts")
)
