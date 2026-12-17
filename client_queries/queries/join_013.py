#!/usr/bin/env python3
# compare: ordered
# an aggregate over a join
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
o = spark.read.parquet(tpch("orders"))
c = spark.read.parquet(tpch("customer"))
emit(o.join(c, o.o_custkey == c.c_custkey).groupBy(c.c_mktsegment).agg(F.sum(o.o_totalprice).alias("total"), F.count("*").alias("n")).orderBy("c_mktsegment"))
