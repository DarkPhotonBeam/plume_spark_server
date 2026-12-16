#!/usr/bin/env python3
# a negative step
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
emit(spark.range(10, 0, -3))
