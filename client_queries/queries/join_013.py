#!/usr/bin/env python3
# compare: ordered
# an aggregate over a join
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
o = spark.read.parquet(data("small.parquet"))
c = spark.read.parquet(data("customers_small.parquet"))
emit(o.join(c, o.customer_id == c.customer_id).groupBy(c.country).agg(F.sum(o.amount).alias("total"), F.count("*").alias("n")).orderBy("country"))
