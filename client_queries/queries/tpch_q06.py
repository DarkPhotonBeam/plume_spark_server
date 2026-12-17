#!/usr/bin/env python3
# TPC-H Q6 (sf1): forecasting revenue change
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


li = t("lineitem")
emit(li.filter((F.col("l_shipdate") >= F.lit(date(1994, 1, 1))) & (F.col("l_shipdate") < F.lit(date(1995, 1, 1)))
               & F.col("l_discount").between(D("0.05"), D("0.07")) & (F.col("l_quantity") < 24))
    .agg(F.sum(F.col("l_extendedprice") * F.col("l_discount")).alias("revenue")))
