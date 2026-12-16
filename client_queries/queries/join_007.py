#!/usr/bin/env python3
# left anti join
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(c.join(o, c.customer_id == o.customer_id, "left_anti"))
