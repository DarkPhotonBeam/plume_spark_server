#!/usr/bin/env python3
# compare: ordered
# a global distinct count
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.agg(F.countDistinct("c_mktsegment"), F.count("*")))
