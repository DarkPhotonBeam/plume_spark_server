#!/usr/bin/env python3
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
emit(spark.read.parquet(data("small.parquet")).limit(30).orderBy(F.col("status").asc(), F.col("amount").desc()))
