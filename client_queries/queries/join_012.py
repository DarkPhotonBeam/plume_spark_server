#!/usr/bin/env python3
# keys of different types (int vs bigint: the int side gets a cast key column)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(c.join(o.select(F.col("order_id").alias("oid"), "amount"), c.customer_id == F.col("oid")).select("customer_id", "oid", "amount", "name"))
