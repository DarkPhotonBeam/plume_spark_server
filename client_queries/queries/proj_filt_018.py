#!/usr/bin/env python3
# a string comparison with the literal on the left
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(F.lit("N") > F.col("status")).select("order_id", "status"))
