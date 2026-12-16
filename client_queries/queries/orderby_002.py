#!/usr/bin/env python3
# compare: ordered
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
emit(spark.read.parquet(data("small.parquet")).filter(F.col("status") == "PAID").orderBy(F.col("amount").asc_nulls_last(), "order_id").limit(20).select("order_id", "customer_id", "amount", "is_priority"))
