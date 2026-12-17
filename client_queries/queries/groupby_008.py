#!/usr/bin/env python3
# compare: ordered
# a distinct count (no two-phase split)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("orders"))
emit(df.groupBy("o_orderstatus").agg(F.countDistinct("o_custkey")).orderBy("o_orderstatus"))
