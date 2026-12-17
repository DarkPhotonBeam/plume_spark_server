#!/usr/bin/env python3
# TPC-H Q17 (sf1): small-quantity-order revenue; the correlated avg as an aggregate joined back
from decimal import Decimal as D
from datetime import date
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()


def t(name):
    return spark.read.parquet(tpch(name))


p = t("part").filter((F.col("p_brand") == "Brand#23") & (F.col("p_container") == "MED BOX"))
li = t("lineitem")
limits = (t("lineitem").groupBy(F.col("l_partkey").alias("lim_partkey"))
          .agg(F.avg("l_quantity").alias("avg_qty"))
          .select("lim_partkey", (F.lit(D("0.2")) * F.col("avg_qty")).alias("lim_qty")))
j = li.join(p, p.p_partkey == li.l_partkey).join(limits, limits.lim_partkey == p.p_partkey)
emit(j.filter(F.col("l_quantity") < F.col("lim_qty"))
    .agg(F.sum("l_extendedprice").alias("total"))
    .select((F.col("total") / F.lit(D("7.0"))).alias("avg_yearly")))
