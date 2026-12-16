#!/usr/bin/env python3
# compare: ordered
# an offset past a limit's rows (0 rows)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.orderBy("order_id").limit(10).offset(20))
