#!/usr/bin/env python3
# compare: ordered
# TPC-H Q5 (sf1): local supplier volume
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


r = t("region").filter(F.col("r_name") == "ASIA")
n = t("nation")
s = t("supplier")
c = t("customer")
o = t("orders").filter((F.col("o_orderdate") >= F.lit(date(1994, 1, 1))) & (F.col("o_orderdate") < F.lit(date(1995, 1, 1))))
li = t("lineitem")
j = (c.join(o, c.c_custkey == o.o_custkey)
     .join(li, li.l_orderkey == o.o_orderkey)
     .join(s, (li.l_suppkey == s.s_suppkey) & (c.c_nationkey == s.s_nationkey))
     .join(n, s.s_nationkey == n.n_nationkey)
     .join(r, n.n_regionkey == r.r_regionkey))
emit(j.groupBy("n_name")
    .agg(F.sum((F.col("l_extendedprice") * (1 - F.col("l_discount")))).alias("revenue"))
    .orderBy(F.col("revenue").desc()))
