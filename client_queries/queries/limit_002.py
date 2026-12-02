#!/usr/bin/env python3
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
emit(spark.read.parquet(data("small.parquet")).limit(1).select("amount", "customer_id", "status", "is_priority").filter(F.col("amount") < 100))
