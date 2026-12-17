#!/usr/bin/env python3
# != (sent as not(a == b))
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.filter(F.col("c_mktsegment") != "BUILDING").select("c_custkey", "c_mktsegment"))
