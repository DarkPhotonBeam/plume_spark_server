#!/usr/bin/env python3
# compare: ordered
# a project over an aggregate, reordering
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.groupBy("c_mktsegment").agg(F.max("c_acctbal").alias("mx"), F.count("*").alias("n")).select("n", "c_mktsegment", "mx").orderBy("c_mktsegment"))
