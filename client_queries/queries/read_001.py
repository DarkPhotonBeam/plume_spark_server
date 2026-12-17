#!/usr/bin/env python3
from common import session, emit, fixture

spark = session()
emit(spark.read.parquet(fixture("orders.parquet", remote=True)))
