#!/usr/bin/env python3
# compare: ordered
# a limit, then a sort over its rows
from common import session, emit, data
from pyspark.sql import functions as F

spark = session()
emit(spark.read.parquet(data("small.parquet")).orderBy("order_id").limit(30).orderBy(F.col("status").asc(), F.col("amount").desc(), "order_id"))
