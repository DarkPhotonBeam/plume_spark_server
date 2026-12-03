#!/usr/bin/env python3
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
orders = spark.read.parquet(data("small.parquet"))
customers = spark.read.parquet(data("customers_small.parquet"))
df2 = orders.filter(orders.amount > 100)
emit(
customers.join(df2, customers.customer_id == df2.customer_id)
)
