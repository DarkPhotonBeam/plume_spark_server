#!/usr/bin/env python3
# TPC-H Q6 shape with double literals (decimal compared as double)
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
li = spark.read.parquet(fixture("lineitem_sample.parquet", remote=True))
emit(li.filter((F.col("l_shipdate") >= F.lit(date(1994, 1, 1))) & (F.col("l_shipdate") < F.lit(date(1995, 1, 1)))
               & F.col("l_discount").between(0.05, 0.07) & (F.col("l_quantity") < 24))
    .agg(F.sum(F.col("l_extendedprice") * F.col("l_discount")).alias("revenue")))
