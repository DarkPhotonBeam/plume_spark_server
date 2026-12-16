#!/usr/bin/env python3
# left outer join on a condition (customers without orders keep null order columns)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(c.join(o, c.customer_id == o.customer_id, "left").select(c.customer_id, c.name, o.order_id, o.amount))
