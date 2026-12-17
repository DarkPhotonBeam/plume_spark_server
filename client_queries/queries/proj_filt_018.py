#!/usr/bin/env python3
# a string comparison with the literal on the left
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.filter(F.lit("C") > F.col("c_mktsegment")).select("c_custkey", "c_mktsegment"))
