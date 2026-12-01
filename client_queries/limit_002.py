#!/usr/bin/env python3
from common import session
import sys
from pyspark.sql import functions as F

src = sys.argv[1] if len(
    sys.argv) > 1 else "http://127.0.0.1:8000/small.parquet"

spark = session()
print(spark.read.parquet(src).limit(1).select("amount", "customer_id", "status", "is_priority").filter(F.col("amount") < 100).toPandas())
