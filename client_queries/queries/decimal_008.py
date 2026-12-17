#!/usr/bin/env python3
# compare: ordered
# TPC-H Q1 shape over a lineitem sample: decimal arithmetic inside grouped aggregates
from decimal import Decimal as D
from datetime import date
from common import session, emit, data, fixture
from pyspark.sql import functions as F

spark = session()
li = spark.read.parquet(fixture("lineitem_sample.parquet", remote=True))
emit(li.filter(F.col("l_shipdate") <= F.lit(date(1998, 9, 2)))
    .groupBy("l_returnflag", "l_linestatus")
    .agg(F.sum("l_quantity").alias("sum_qty"),
         F.sum("l_extendedprice").alias("sum_base_price"),
         F.sum(F.col("l_extendedprice") * (1 - F.col("l_discount"))).alias("sum_disc_price"),
         F.sum(F.col("l_extendedprice") * (1 - F.col("l_discount")) * (1 + F.col("l_tax"))).alias("sum_charge"),
         F.avg("l_quantity").alias("avg_qty"),
         F.avg("l_extendedprice").alias("avg_price"),
         F.avg("l_discount").alias("avg_disc"),
         F.count("*").alias("count_order"))
    .orderBy("l_returnflag", "l_linestatus"))
