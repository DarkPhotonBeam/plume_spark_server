#!/usr/bin/env python3
# isin and not isin on strings (TPC-H Q12: o_orderpriority)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
o = spark.read.parquet(tpch("orders"))
urgent = F.col("o_orderpriority").isin("1-URGENT", "2-HIGH")
high = o.filter(urgent).groupBy("o_orderstatus").agg(F.count("*").alias("high"))
low = o.filter(~urgent).groupBy("o_orderstatus").agg(F.count("*").alias("low"))
emit(high.join(low, "o_orderstatus"))
