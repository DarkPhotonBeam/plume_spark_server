#!/usr/bin/env python3
from common import session, emit, data

spark = session()
emit(spark.read.parquet(data("small.parquet")).limit(10))
