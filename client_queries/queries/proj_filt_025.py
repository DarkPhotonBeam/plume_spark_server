#!/usr/bin/env python3
# boolean or in a filter (TPC-H Q7: pairs of nations)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
n = spark.read.parquet(tpch("nation"))
emit(n.filter(((F.col("n_name") == "FRANCE") & (F.col("n_regionkey") == 3)) | (F.col("n_name") == "GERMANY")
              | (F.col("n_nationkey") > 22))
      .select("n_nationkey", "n_name", (F.col("n_regionkey") == 1) | (F.col("n_regionkey") == 2)))
