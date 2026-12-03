#!/usr/bin/env python3
# createDataFrame (a LocalRelation) filtered, then joined with a parquet read
from common import session, emit, data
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
	[("NEW", "new order", 1), ("SHIPPED", "on its way", 2), ("CANCELLED", None, 3), ("UNKNOWN", "no match", 4)],
	schema,
)
orders = spark.read.parquet(data("small.parquet"))
emit(orders.join(names.filter(F.col("rank") < 4), on="status").groupBy("status", "label", "rank").count())
