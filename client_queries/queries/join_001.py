#!/usr/bin/env python3
# an inner join on a shared column name
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
# TPC-H column names are unique, so the shared key name comes from aliases
orders = o.filter(o.o_orderkey < 40000).select(F.col("o_custkey").alias("custkey"), "o_orderkey", "o_totalprice", "o_orderstatus", "o_orderdate")
customers = c.select(F.col("c_custkey").alias("custkey"), "c_name", "c_mktsegment")
emit(orders.join(customers, on="custkey").select("custkey", "o_orderkey", "o_totalprice", "o_orderstatus", "c_name", "c_mktsegment", "o_orderdate"))
