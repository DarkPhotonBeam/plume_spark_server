#!/usr/bin/env python3
# compare: ordered
# TPC-H Q4 (sf1): order priority checking; EXISTS as a left semi join
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


o = t("orders").filter((F.col("o_orderdate") >= F.lit(date(1993, 7, 1))) & (F.col("o_orderdate") < F.lit(date(1993, 10, 1))))
li = t("lineitem").filter(F.col("l_commitdate") < F.col("l_receiptdate"))
emit(o.join(li, o.o_orderkey == li.l_orderkey, "left_semi")
    .groupBy("o_orderpriority")
    .agg(F.count("*").alias("order_count"))
    .orderBy("o_orderpriority"))
