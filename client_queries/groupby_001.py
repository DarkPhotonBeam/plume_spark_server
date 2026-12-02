#!/usr/bin/env python3
from common import session, emit
import sys
from pyspark.sql import functions as F

src = sys.argv[1] if len(
    sys.argv) > 1 else "http://127.0.0.1:8000/small.parquet"

spark = session()
emit(spark.read.parquet(src).groupBy("status").agg(
	F.avg("amount").alias("avg_amount"),
	F.count("*")
).orderBy(F.col("status").asc()))
