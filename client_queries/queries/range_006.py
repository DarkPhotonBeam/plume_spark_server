#!/usr/bin/env python3
# filter and arithmetic on id
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
emit(spark.range(100).filter(F.col("id") > 90).select((F.col("id") * 2).alias("dbl"), "id"))
