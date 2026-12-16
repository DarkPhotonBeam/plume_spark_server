#!/usr/bin/env python3
# cross join
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(c.filter(c.customer_id < 6).select("customer_id", "name").crossJoin(c.filter(c.customer_id < 4).select(F.col("customer_id").alias("cid2"), F.col("country").alias("country2"))))
