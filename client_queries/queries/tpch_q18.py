#!/usr/bin/env python3
# compare: ordered
# TPC-H Q18 (sf1): large volume customer; IN (subquery) as a left semi join
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


big = (t("lineitem").groupBy(F.col("l_orderkey").alias("big_orderkey"))
       .agg(F.sum("l_quantity").alias("big_qty"))
       .filter(F.col("big_qty") > 300))
c = t("customer")
o = t("orders")
li = t("lineitem")
j = (o.join(big, o.o_orderkey == big.big_orderkey, "left_semi")
     .join(c, c.c_custkey == o.o_custkey)
     .join(li, o.o_orderkey == li.l_orderkey))
emit(j.groupBy("c_name", "c_custkey", "o_orderkey", "o_orderdate", "o_totalprice")
    .agg(F.sum("l_quantity").alias("sum_qty"))
    .orderBy(F.col("o_totalprice").desc(), "o_orderdate")
    .limit(100))
