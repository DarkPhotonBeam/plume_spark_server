#!/usr/bin/env python3
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
emit(spark.read.parquet(data("small.parquet")).orderBy(F.col("amount").desc()))
