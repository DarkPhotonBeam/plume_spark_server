#!/usr/bin/env python3
# an inner join on a condition: both key columns, of the same name, are in the result
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
orders = o.filter(o.o_totalprice > 450000).select(F.col("o_custkey").alias("custkey"), "o_orderkey", "o_totalprice", "o_orderdate")
customers = c.select(F.col("c_custkey").alias("custkey"), "c_name", "c_acctbal")
emit(customers.join(orders, customers.custkey == orders.custkey))
