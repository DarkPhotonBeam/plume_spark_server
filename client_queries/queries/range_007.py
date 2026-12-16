#!/usr/bin/env python3
# compare: ordered
# an aggregate over a range
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
emit(spark.range(1000).groupBy((F.col("id") >= 500).alias("hi")).agg(F.sum("id").alias("s"), F.count("*").alias("n")).orderBy("hi"))
