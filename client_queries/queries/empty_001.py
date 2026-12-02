#!/usr/bin/env python3
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(F.col("amount") < 0))
