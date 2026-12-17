#!/usr/bin/env python3
# compare: ordered
# sum over a bigint column
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("orders"))
emit(df.groupBy("o_orderstatus").agg(F.sum("o_orderkey")).orderBy("o_orderstatus"))
