#!/usr/bin/env python3
# values near the bigint maximum (the row count must not overflow)
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
emit(spark.range(9223372036854775800, 9223372036854775807, 3))
