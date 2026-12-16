#!/usr/bin/env python3
# a computed equi key (appended key column)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(o.filter(o.order_id < 300).join(c, (o.customer_id + 1) == c.customer_id).select(o.order_id, o.customer_id, c.customer_id.alias("cid")))
