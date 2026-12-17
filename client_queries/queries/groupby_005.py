#!/usr/bin/env python3
# compare: ordered
# sum/avg over an int column (DuckDB: HUGEINT, Spark: BIGINT)
from common import session, emit, tpch
from pyspark.sql import functions as F

spark = session()
df = spark.read.parquet(tpch("part"))
emit(df.groupBy("p_mfgr").agg(F.sum("p_size"), F.count("p_size"), F.avg("p_size")).orderBy("p_mfgr"))
