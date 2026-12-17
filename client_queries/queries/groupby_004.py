#!/usr/bin/env python3
# compare: ordered
# a grouped aggregate over no rows: no rows
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.filter(F.col("c_acctbal") < -1000).groupBy("c_mktsegment").count())
