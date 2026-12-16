#!/usr/bin/env python3
# compare: ordered
# sum/avg over an int column (DuckDB: HUGEINT, Spark: BIGINT)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
df = spark.read.parquet(data("small.parquet"))
emit(df.groupBy("status").agg(F.sum("customer_id"), F.count("customer_id"), F.avg("customer_id")).orderBy("status"))
