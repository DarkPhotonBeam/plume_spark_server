#!/usr/bin/env python3
# an equi key plus a residual predicate across both sides
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(o.join(c, (o.customer_id == c.customer_id) & (o.amount * 50 > c.credit_limit)).select(o.order_id, o.amount, c.credit_limit))
