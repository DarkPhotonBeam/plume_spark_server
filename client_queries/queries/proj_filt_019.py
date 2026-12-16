#!/usr/bin/env python3
# a timestamp ordering comparison
from common import session, emit, data
from pyspark.sql import functions as F
from datetime import datetime, timezone
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.filter(F.col("order_ts") >= F.lit(datetime(2025, 7, 1, tzinfo=timezone.utc))).select("order_id", "order_ts"))
