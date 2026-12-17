#!/usr/bin/env python3
# isin on integers, combined with or (TPC-H Q16 sizes, Q19 brand/size groups)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
p = spark.read.parquet(tpch("part"))
emit(p.filter(F.col("p_size").isin(49, 14, 23, 45, 19, 3, 36, 9)
              | ((F.col("p_brand") == "Brand#12") & F.col("p_container").isin("SM CASE", "SM BOX")))
      .select("p_partkey", "p_brand", "p_size", F.col("p_size").isin(1, 2, 3).alias("tiny")))
