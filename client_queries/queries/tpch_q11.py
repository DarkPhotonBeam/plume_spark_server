#!/usr/bin/env python3
# TPC-H Q11 (sf1): important stock identification; the HAVING subquery as a cross join with the total
# (unordered compare: equal values make ORDER BY value DESC ambiguous)
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


ps = t("partsupp")
s = t("supplier")
n = t("nation").filter(F.col("n_name") == "JAPAN")
j = ps.join(s, ps.ps_suppkey == s.s_suppkey).join(n, s.s_nationkey == n.n_nationkey)
stock = F.col("ps_supplycost") * F.col("ps_availqty")
values = j.groupBy("ps_partkey").agg(F.sum(stock).alias("value"))
threshold = j.agg(F.sum(stock).alias("total")).select((F.col("total") * F.lit(D("0.0001"))).alias("threshold"))
emit(values.crossJoin(threshold)
    .filter(F.col("value") > F.col("threshold"))
    .select("ps_partkey", "value")
    .orderBy(F.col("value").desc()))
