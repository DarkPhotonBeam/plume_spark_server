#!/usr/bin/env python3
# local parquet joined with remote parquet
from common import session, emit, data, local_data

spark = session()
orders = spark.read.parquet(local_data("small.parquet"))
customers = spark.read.parquet(data("customers_small.parquet"))
emit(
orders.join(customers, on="customer_id").select("customer_id", "order_id", "amount", "status", "name", "country", "order_ts")
)
