#!/usr/bin/env python3
# computed columns (arithmetic), filtered on one of them
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("supplier"))
emit(df.select((F.col("s_acctbal") - 2).alias("d"), (F.col("s_suppkey") + 1).alias("next_id"), "s_name").filter(F.col("d") > 5000))
