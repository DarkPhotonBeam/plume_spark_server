#!/usr/bin/env python3
# createDataFrame (a LocalRelation) filtered, then joined with a parquet read
from common import session, emit, tpch
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

spark = session()
# a StructType rather than a DDL string: pyspark would parse that through AnalyzePlan ddl_parse
schema = StructType([
	StructField("status", StringType()),
	StructField("label", StringType()),
	StructField("rank", IntegerType()),
])
names = spark.createDataFrame(
	[("O", "open", 1), ("F", "fulfilled", 2), ("P", None, 3), ("X", "no match", 4)],
	schema,
)
orders = spark.read.parquet(tpch("orders")).select(F.col("o_orderstatus").alias("status"), "o_orderkey")
emit(orders.join(names.filter(F.col("rank") < 4), on="status").groupBy("status", "label", "rank").count())
