#!/usr/bin/env python3
# compare: ordered
# several keys and aggregate kinds
from common import session, emit, fixture
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(fixture("orders.parquet", remote=True))
emit(df.groupBy("status", "is_priority").agg(F.min("order_ts"), F.max("order_id"), F.avg("amount"), F.count("*")).orderBy("status", "is_priority"))
