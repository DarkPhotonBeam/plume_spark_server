#!/usr/bin/env python3
# full outer join, unmatched rows on both sides
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(o.filter(o.amount > 450).join(c.filter(c.customer_id < 600), o.customer_id == c.customer_id, "full").select(o.order_id, c.customer_id, c.name))
