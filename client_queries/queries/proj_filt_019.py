#!/usr/bin/env python3
# a timestamp ordering comparison
from common import session, emit, fixture
from pyspark.sql import functions as F
from datetime import datetime, timezone
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.filter(F.col("order_ts") >= F.lit(datetime(2025, 7, 1, tzinfo=timezone.utc))).select("order_id", "order_ts"))
