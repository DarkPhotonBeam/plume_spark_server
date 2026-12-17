#!/usr/bin/env python3
# compare: ordered
# TPC-H Q3 (sf1): shipping priority
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


c = t("customer").filter(F.col("c_mktsegment") == "BUILDING")
o = t("orders").filter(F.col("o_orderdate") < F.lit(date(1995, 3, 15)))
li = t("lineitem").filter(F.col("l_shipdate") > F.lit(date(1995, 3, 15)))
j = c.join(o, c.c_custkey == o.o_custkey).join(li, li.l_orderkey == o.o_orderkey)
emit(j.groupBy("l_orderkey", "o_orderdate", "o_shippriority")
    .agg(F.sum((F.col("l_extendedprice") * (1 - F.col("l_discount")))).alias("revenue"))
    .select("l_orderkey", "revenue", "o_orderdate", "o_shippriority")
    .orderBy(F.col("revenue").desc(), "o_orderdate")
    .limit(10))
