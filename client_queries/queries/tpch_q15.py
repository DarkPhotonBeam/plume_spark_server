#!/usr/bin/env python3
# compare: ordered
# TPC-H Q15 (sf1): top supplier; the max subquery as an aggregate joined back
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


li = t("lineitem").filter((F.col("l_shipdate") >= F.lit(date(1996, 1, 1))) & (F.col("l_shipdate") < F.lit(date(1996, 4, 1))))
revenue = li.groupBy(F.col("l_suppkey").alias("supplier_no")).agg(F.sum((F.col("l_extendedprice") * (1 - F.col("l_discount")))).alias("total_revenue"))
top = revenue.agg(F.max("total_revenue").alias("max_revenue"))
s = t("supplier")
emit(s.join(revenue, s.s_suppkey == revenue.supplier_no)
    .join(top, revenue.total_revenue == top.max_revenue)
    .select("s_suppkey", "s_name", "s_address", "s_phone", "total_revenue")
    .orderBy("s_suppkey"))
