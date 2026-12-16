#!/usr/bin/env python3
# != (sent as not(a == b))
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(F.col("status") != "PAID").select("order_id", "status"))
