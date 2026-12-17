#!/usr/bin/env python3
# TPC-H Q14 shape: a ratio of decimal sums
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
li = spark.read.parquet(fixture("lineitem_sample.parquet", remote=True))
sums = li.filter(F.col("l_shipdate") >= F.lit(date(1995, 9, 1))).agg(
    F.sum(F.col("l_extendedprice") * (1 - F.col("l_discount"))).alias("promo"),
    F.sum("l_extendedprice").alias("total"))
emit(sums.select((F.lit(D("100.00")) * F.col("promo") / F.col("total")).alias("ratio")))
