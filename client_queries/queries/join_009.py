#!/usr/bin/env python3
# a join with only a non-equi condition (keyless + residual)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(o.filter(o.order_id < 40).join(c.filter(c.customer_id < 30), o.customer_id < c.customer_id).select(o.order_id, o.customer_id, c.customer_id.alias("cid")))
