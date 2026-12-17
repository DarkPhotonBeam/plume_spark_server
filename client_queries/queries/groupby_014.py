#!/usr/bin/env python3
# compare: ordered
# groupBy with no aggregates
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("customer"))
emit(df.groupBy("c_mktsegment").agg(F.count("*")).select("c_mktsegment").orderBy("c_mktsegment"))
