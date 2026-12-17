#!/usr/bin/env python3
# compare: ordered
# TPC-H Q10 (sf1): returned item reporting
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


c = t("customer")
o = t("orders").filter((F.col("o_orderdate") >= F.lit(date(1993, 10, 1))) & (F.col("o_orderdate") < F.lit(date(1994, 1, 1))))
li = t("lineitem").filter(F.col("l_returnflag") == "R")
n = t("nation")
j = (c.join(o, c.c_custkey == o.o_custkey)
     .join(li, li.l_orderkey == o.o_orderkey)
     .join(n, c.c_nationkey == n.n_nationkey))
emit(j.groupBy("c_custkey", "c_name", "c_acctbal", "c_phone", "n_name", "c_address", "c_comment")
    .agg(F.sum((F.col("l_extendedprice") * (1 - F.col("l_discount")))).alias("revenue"))
    .select("c_custkey", "c_name", "revenue", "c_acctbal", "n_name", "c_address", "c_phone", "c_comment")
    .orderBy(F.col("revenue").desc())
    .limit(20))
