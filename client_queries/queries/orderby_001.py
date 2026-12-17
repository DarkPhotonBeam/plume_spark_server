#!/usr/bin/env python3
# compare: ordered
from common import session, emit, fixture
from pyspark.sql import functions as F

spark = session()
emit(spark.read.parquet(fixture("orders.parquet", remote=True)).orderBy(F.col("amount").desc(), "order_id"))
