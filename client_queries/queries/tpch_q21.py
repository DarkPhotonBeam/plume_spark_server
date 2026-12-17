#!/usr/bin/env python3
# compare: ordered
# TPC-H Q21 (sf1): suppliers who kept orders waiting; EXISTS / NOT EXISTS as semi / anti joins with a
# non-equality condition (l_suppkey <> l1.l_suppkey)
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


s = t("supplier")
n = t("nation").filter(F.col("n_name") == "SAUDI ARABIA")
o = t("orders").filter(F.col("o_orderstatus") == "F")
l1 = t("lineitem").filter(F.col("l_receiptdate") > F.col("l_commitdate"))
l2 = t("lineitem").select(F.col("l_orderkey").alias("l2_orderkey"), F.col("l_suppkey").alias("l2_suppkey"))
l3 = (t("lineitem").filter(F.col("l_receiptdate") > F.col("l_commitdate"))
      .select(F.col("l_orderkey").alias("l3_orderkey"), F.col("l_suppkey").alias("l3_suppkey")))
j = (l1.join(s, s.s_suppkey == l1.l_suppkey)
     .join(o, o.o_orderkey == l1.l_orderkey)
     .join(n, s.s_nationkey == n.n_nationkey))
j = j.join(l2, (l2.l2_orderkey == j.l_orderkey) & (l2.l2_suppkey != j.l_suppkey), "left_semi")
j = j.join(l3, (l3.l3_orderkey == j.l_orderkey) & (l3.l3_suppkey != j.l_suppkey), "left_anti")
emit(j.groupBy("s_name")
    .agg(F.count("*").alias("numwait"))
    .orderBy(F.col("numwait").desc(), "s_name")
    .limit(100))
