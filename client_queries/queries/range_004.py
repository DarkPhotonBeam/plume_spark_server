#!/usr/bin/env python3
# an empty range
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
emit(spark.range(5, 5))
