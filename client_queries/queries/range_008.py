#!/usr/bin/env python3
# compare: ordered
# a sort and limit over a range
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
emit(spark.range(1000).orderBy(F.col("id").desc()).limit(5))
