#!/usr/bin/env python3
# a range joined with parquet (bigint id vs int customer_id: a cast key)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
r = spark.range(1, 20)
emit(r.join(o, r.id == o.customer_id).select("id", "order_id", "amount"))
