#!/usr/bin/env python3
# compare: ordered
# stacked offsets add up
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("order_id").offset(2).offset(3).limit(4))
