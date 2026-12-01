#!/usr/bin/env python3
from common import session
import sys
from pyspark.sql import functions as F

src = sys.argv[1] if len(
    sys.argv) > 1 else "http://127.0.0.1:8000/small.parquet"

spark = session()
print(spark.read.parquet(src).filter(F.col("status") == "PAID").orderBy(F.col("amount").asc_nulls_last()).limit(20).select("order_id", "customer_id", "amount", "is_priority").toPandas())
