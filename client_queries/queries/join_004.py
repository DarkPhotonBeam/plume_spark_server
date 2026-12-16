#!/usr/bin/env python3
# right outer join
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(o.filter(o.amount > 400).join(c, o.customer_id == c.customer_id, "right").select(c.customer_id, c.country, o.order_id))
