#!/usr/bin/env python3
# a left outer join with a one-sided condition (must not filter the left input)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(c.filter(c.customer_id < 50).join(o, (c.customer_id == o.customer_id) & (o.amount > 300), "left").select(c.customer_id, o.order_id, o.amount))
