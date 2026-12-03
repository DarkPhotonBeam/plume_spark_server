#!/usr/bin/env python3
# remote CSV with a header, no inferSchema: every column is a string
from common import session, emit, fixture

spark = session()
emit(spark.read.option("header", True).csv(fixture("orders.csv", remote=True)))
