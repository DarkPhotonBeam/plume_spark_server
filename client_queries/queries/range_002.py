#!/usr/bin/env python3
# start, end and a step that does not divide the span
from common import session, emit, data
from pyspark.sql import functions as F
spark = session()
emit(spark.range(5, 50, 7))
